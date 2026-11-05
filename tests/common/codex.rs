/// A text-only Codex fixture supporting exec and a completed app-server turn.
pub const COMPLETE: &str = r#"#!/usr/bin/env python3
import json, sys
sid = '11111111-2222-4333-8444-555555555555'
if 'app-server' not in sys.argv:
    sys.stdin.read()
    print('session id: ' + sid, flush=True)
    sys.exit(0)
def emit(value): print(json.dumps(value), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    method = request['method']
    if method == 'initialized': continue
    if method == 'initialize': result = {}
    elif method in ['thread/start', 'thread/resume', 'thread/fork']:
        result = {'thread': {'id': sid}}
    elif method == 'turn/start':
        turn = {'id': 'turn-1', 'status': 'inProgress'}
        emit({'id': request['id'], 'result': {'turn': turn}})
        emit({'method': 'turn/started', 'params': {'threadId': sid, 'turn': turn}})
        emit({'method': 'item/completed', 'params': {'threadId': sid, 'turnId': 'turn-1', 'item': {'type': 'agentMessage', 'text': 'done', 'phase': 'final_answer'}}})
        emit({'method': 'turn/completed', 'params': {'threadId': sid, 'turn': {'id': 'turn-1', 'status': 'completed'}}})
        continue
    else: raise Exception(method)
    emit({'id': request['id'], 'result': result})
"#;
