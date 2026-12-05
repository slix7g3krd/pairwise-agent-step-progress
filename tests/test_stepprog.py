import pytest
import ai.stepprog as mod

CASES = [
    ("stp_event_push", (1,)),
    ("stp_retry_overwrite", (1,)),
    ("stp_cancel_abort", (1,)),
    ("stp_summary_order", (1,)),
    ("stp_terminal_state", (1,)),
    ("stp_result_archive", (1,)),
    ("load_stepprog", (1,)),
    ("build_stepprog", (1,)),
    ("render_stepprog", (1,)),
    ("validate_stepprog", (1,)),
    ("metrics_stepprog", (1,)),
    ("audit_stepprog", (1,)),
    ("fallback_stepprog", (1,)),
    ("determinism_stepprog", (1,)),
    ("replay_stepprog", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
