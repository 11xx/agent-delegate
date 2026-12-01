#![allow(dead_code)]

#[path = "executable.rs"]
pub mod executable;

use serde_json::{json, Value};
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

pub struct Fixture {
    pub root: PathBuf,
    pub repo: PathBuf,
    pub manifest: PathBuf,
}

impl Fixture {
    pub fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/swarm-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let repo = root.join("repo");
        let bin = root.join("bin");
        fs::create_dir_all(&repo).unwrap();
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(root.join("state")).unwrap();
        executable::write_executable(&bin.join("systemctl"), "#!/bin/sh\nexit 1\n");
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '%s\\n' '[]'\n",
        );
        executable::write_executable(
            &bin.join("arc"),
            "#!/bin/sh\necho 'fixture ledger unavailable' >&2\nexit 1\n",
        );
        executable::write_executable(
            &bin.join("agent-routing"),
            r#"#!/usr/bin/env python3
import json, os, sys
a=sys.argv[1:]
def opt(k, default): return a[a.index(k)+1] if k in a else default
model_file=os.path.join(os.environ['SWARM_FIXTURE_ROOT'],'model')
model=open(model_file).read().strip() if os.path.exists(model_file) else 'fixture-model'
v={'backend':opt('--backend','pi'),'effort':'low','model':model,'profile':a[1],
   'provider':'fixture','route_version':'fixture','stability':'stable'}
if a[0]=='validate':
    v.update(canonical_model=opt('--model',model),backend_model=opt('--model',model),
             model=opt('--model',model),effort=opt('--effort','low'),base_profile=opt('--profile','execute'),
             reason=opt('--reason','fixture'),selection_kind='operator-directed')
print(json.dumps(v))
"#,
        );
        executable::write_executable(
            &bin.join("pi"),
            r#"#!/usr/bin/env python3
import fcntl, json, os, sys, time
root=os.environ['SWARM_FIXTURE_ROOT']
brief=(json.loads(sys.stdin.readline())['message'] if '--mode' in sys.argv and 'rpc' in sys.argv else sys.stdin.read())
name=next((line.split(':',1)[1].strip() for line in brief.splitlines() if line.startswith('lane:')), 'unknown')
mode=next((line.split(':',1)[1].strip() for line in brief.splitlines() if line.startswith('mode:')), 'success')
args=sys.argv[1:]
session=args[args.index('--session-id')+1] if '--session-id' in args else args[args.index('--session')+1]
counter=os.path.join(root,name+'.count')
with open(counter,'a+') as c:
    fcntl.flock(c,fcntl.LOCK_EX); c.seek(0); n=int(c.read() or '0')+1
    c.seek(0); c.truncate(); c.write(str(n)); c.flush()
with open(os.path.join(root,'sessions.jsonl'),'a') as out:
    out.write(json.dumps({'lane':name,'session':session,'resume':'--session' in args,'attempt':n})+'\n')
with open(os.path.join(root,'activity.jsonl'),'a') as out:
    out.write(json.dumps({'lane':name,'kind':'started','time':time.monotonic()})+'\n')
open(os.path.join(root,name+'.started'),'w').close()
print('working',flush=True)
time.sleep(0.1)
if mode=='hold':
    deadline=time.monotonic()+20
    while not os.path.exists(os.path.join(root,'release')):
        if time.monotonic()>deadline: sys.exit(90)
        time.sleep(0.01)
if mode=='capacity' and n<=3:
    print('ERROR: Selected model is at capacity.',file=sys.stderr,flush=True); sys.exit(1)
if mode=='quota':
    print('Error: You\'ve hit your usage limit',file=sys.stderr,flush=True); sys.exit(1)
if mode=='policy':
    print('Error: HTTP 403 TOS_VIOLATION: account disabled for violation of terms of service',file=sys.stderr,flush=True); sys.exit(1)
if mode=='auth':
    print('Authentication required. Please log in again.',file=sys.stderr,flush=True); sys.exit(1)
if mode=='fail': sys.exit(7)
with open(os.path.join(root,'activity.jsonl'),'a') as out:
    out.write(json.dumps({'lane':name,'kind':'finished','time':time.monotonic()})+'\n')
print('complete',flush=True)
"#,
        );
        let manifest = root.join("manifest.json");
        Self {
            root,
            repo,
            manifest,
        }
    }

    pub fn lane(&self, id: &str, mode: &str) -> Value {
        let brief = self.root.join(format!("{id}.md"));
        fs::write(&brief, format!("lane: {id}\nmode: {mode}\n")).unwrap();
        json!({"id":id,"repo":self.repo,"brief":brief,"profile":"execute","backend":"pi",
            "subject":{"change":format!("fixture-{id}")},"memory_max":"64M"})
    }

    pub fn write(&self, lanes: Vec<Value>) -> Value {
        let manifest = json!({"schema":"agent-delegate-swarm/1","id":"fixture",
            "guards":{"max_running":2,"build_slots":1,"build_jobs":1,"cpu_quota_percent":null,
                "memory_floor_bytes":0,"disk_floor_bytes":0},
            "capacity_backoff_seconds":[1,1,1],"warm_seconds":60,"lanes":lanes});
        self.write_value(&manifest);
        manifest
    }

    pub fn write_value(&self, manifest: &Value) {
        fs::write(&self.manifest, serde_json::to_vec_pretty(manifest).unwrap()).unwrap();
    }

    pub fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    self.root.join("bin").display(),
                    std::env::var("PATH").unwrap()
                ),
            )
            .env("HOME", &self.root)
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("GIT_CONFIG_GLOBAL", self.root.join("gitconfig"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("SWARM_FIXTURE_ROOT", &self.root)
            .env("PI_CODING_AGENT_DIR", self.root.join("pi"))
            .env("PI_CODING_AGENT_SESSION_DIR", self.root.join("pi/sessions"))
            .env("CODEX_HOME", self.root.join("codex"))
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"))
            .env_remove("ARC_ACTOR")
            .env_remove("ARC_SESSION")
            .env_remove("ARC_SESSION_LINK")
            .env_remove("AGENT_DELEGATE_CPU_QUOTA_PERCENT")
            .env_remove("AGENT_DELEGATE_CPU_QUOTA_BEST_EFFORT")
            .current_dir(&self.repo);
        command
    }

    pub fn invoke(&self, arguments: &[&str]) -> Output {
        self.command().args(arguments).output().unwrap()
    }

    pub fn start(&self) -> Output {
        self.command()
            .args(["swarm", "start"])
            .arg(&self.manifest)
            .arg("--foreground")
            .output()
            .unwrap()
    }

    pub fn state(&self) -> Value {
        let output = self.invoke(&["swarm", "status", "fixture"]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()["state"].clone()
    }

    pub fn maybe_state(&self) -> Option<Value> {
        let output = self.invoke(&["swarm", "status", "fixture"]);
        output
            .status
            .success()
            .then(|| serde_json::from_slice::<Value>(&output.stdout).unwrap()["state"].clone())
    }

    pub fn wait(&self, description: &str, mut predicate: impl FnMut() -> bool) {
        self.wait_for(Duration::from_secs(30), description, &mut predicate)
    }

    pub fn wait_for(
        &self,
        timeout: Duration,
        description: &str,
        mut predicate: impl FnMut() -> bool,
    ) {
        let deadline = Instant::now() + timeout;
        while !predicate() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {description}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::write(self.root.join("release"), "release");
        // Keep failed fixtures for diagnosis, but let every fake backend finish.
    }
}
