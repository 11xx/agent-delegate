//! Holds every test process to the test slice and to a scratch state home
//! before any test in it runs, whether cargo started the executable or not. A
//! run launched with the operator's agent-delegate.slice would set that
//! slice's limits, and one enrolled from the test process itself would take a
//! seat in the operator's host admission ledger.
//!
//! An unset AGENT_DELEGATE_SLICE becomes agent-delegate-test.slice; a slice
//! nested in it is kept; anything else, the empty value and
//! agent-delegate.slice included, ends the process before a test starts.
//! AGENT_DELEGATE_TESTING is set as well, so the library refuses the
//! operator's slice in every process the tests start.
//!
//! XDG_STATE_HOME becomes a directory under the build output. It is what the
//! test process and every child that names no state home of its own resolve
//! state under; a fixture that passes its own to a child is unaffected.

const TEST_SLICE: &str = "agent-delegate-test.slice";
const TEST_STATE_HOME: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/target/test-state-home");

/// Runs from the executable's init array, before `main` and so before any
/// test thread.
#[used]
#[link_section = ".init_array"]
static GUARD: extern "C" fn() = guard;

extern "C" fn guard() {
    match std::env::var("AGENT_DELEGATE_SLICE") {
        Err(std::env::VarError::NotPresent) => {
            std::env::set_var("AGENT_DELEGATE_SLICE", TEST_SLICE)
        }
        Ok(slice) if is_test_slice(&slice) => {}
        other => {
            eprintln!(
                "test slice guard: AGENT_DELEGATE_SLICE={other:?} is not {TEST_SLICE} or a slice inside it; refusing to run tests that could set the operator's slice limits"
            );
            std::process::exit(101);
        }
    }
    std::env::set_var("AGENT_DELEGATE_TESTING", "1");
    std::env::set_var("XDG_STATE_HOME", TEST_STATE_HOME);
}

fn is_test_slice(slice: &str) -> bool {
    slice == TEST_SLICE
        || slice
            .strip_prefix("agent-delegate-test-")
            .and_then(|rest| rest.strip_suffix(".slice"))
            .is_some_and(|stem| !stem.is_empty())
}
