//! Ownership verification reads a process's identity from `/proc` in several
//! steps. Under host load a playground or backend that a concurrent closer
//! kills can exit between those reads; these tests hold each interleaving by
//! ending the process inside the owner-token read.

use super::{
    process_identity, process_owner_token, validate_owned_identity_reading, StopAttempt,
    PLAYGROUND_OWNER_TOKEN_ENV,
};
use anyhow::Result;
use std::cell::RefCell;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

const TOKEN: &str = "playground:fixture:owner";

fn spawn_owned() -> Child {
    Command::new("sleep")
        .arg("30")
        .env(PLAYGROUND_OWNER_TOKEN_ENV, TOKEN)
        .process_group(0)
        .spawn()
        .unwrap()
}

fn validate_with(
    pid: u32,
    read_owner_token: &dyn Fn(u32, &str) -> Result<Option<String>>,
) -> StopAttempt {
    let identity = process_identity(pid).unwrap();
    validate_owned_identity_reading(
        pid,
        identity.process_group_id,
        identity.start_time_ticks,
        TOKEN,
        PLAYGROUND_OWNER_TOKEN_ENV,
        read_owner_token,
    )
}

fn await_zombie(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !super::process_is_zombie(pid) {
        assert!(Instant::now() < deadline, "pid {pid} never became a zombie");
        thread::sleep(Duration::from_millis(5));
    }
}

/// A process reaped after its group and start time matched is gone. Reporting
/// it uncertain makes `cancel` fail and records the playground's cleanup as
/// uncertain although nothing is left to stop.
#[test]
fn owned_process_reaped_before_its_token_is_read_is_already_gone() {
    let child = RefCell::new(spawn_owned());
    let pid = child.borrow().id();
    let attempt = validate_with(pid, &|pid, name| {
        let mut child = child.borrow_mut();
        child.kill().unwrap();
        child.wait().unwrap();
        process_owner_token(pid, name)
    });
    assert_eq!(attempt, StopAttempt::AlreadyGone);
}

/// A process that exits but is not yet reaped no longer has an environment to
/// read. This is the state a loaded host most often leaves for a playground
/// whose group a concurrent closer has just killed.
#[test]
fn owned_process_exiting_before_its_token_is_read_is_already_gone() {
    let child = RefCell::new(spawn_owned());
    let pid = child.borrow().id();
    let attempt = validate_with(pid, &|pid, name| {
        child.borrow_mut().kill().unwrap();
        await_zombie(pid);
        process_owner_token(pid, name)
    });
    child.borrow_mut().wait().unwrap();
    assert_eq!(attempt, StopAttempt::AlreadyGone);
}

/// A token that cannot be read from a live process leaves ownership unproven;
/// counting it as gone would let cleanup report a process it never stopped.
#[test]
fn live_process_whose_token_cannot_be_read_stays_uncertain() {
    let mut child = spawn_owned();
    let attempt = validate_with(child.id(), &|_, _| {
        Err(std::io::Error::from_raw_os_error(libc::EACCES).into())
    });
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        matches!(&attempt, StopAttempt::Uncertain(detail) if detail.contains("cannot verify process ownership")),
        "{attempt:?}"
    );
}
