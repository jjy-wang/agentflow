from agentflow.agent.guard import GuardInput, GuardLimits, check, estimate_tokens, tool_fingerprint

LIMITS = GuardLimits(max_steps=3, max_tool_calls=2, wall_clock_seconds=10,
                     token_budget=100, repeat_limit=2)


def _input(**kwargs) -> GuardInput:
    base = dict(step=1, tool_calls=0, tokens=0, elapsed_seconds=0.0)
    base.update(kwargs)
    return GuardInput(**base)


def test_pass_when_inside_limits():
    assert check(_input(), LIMITS).terminate is False


def test_max_steps_gate():
    decision = check(_input(step=4), LIMITS)
    assert decision.terminate and decision.code == "MAX_STEPS"


def test_max_tool_calls_gate():
    decision = check(_input(tool_calls=3), LIMITS)
    assert decision.terminate and decision.code == "MAX_TOOL_CALLS"


def test_wall_clock_gate():
    decision = check(_input(elapsed_seconds=10.5), LIMITS)
    assert decision.terminate and decision.code == "WALL_CLOCK_TIMEOUT"


def test_token_budget_gate():
    decision = check(_input(tokens=101), LIMITS)
    assert decision.terminate and decision.code == "TOKEN_BUDGET"


def test_repeat_fingerprint_gate():
    fingerprint = tool_fingerprint("asset_search", {"query": "10.0.0.1"})
    first = check(_input(fingerprint=fingerprint, repeat_count=0), LIMITS)
    assert first.terminate is False
    repeated = check(_input(fingerprint=fingerprint, last_fingerprint=fingerprint,
                            repeat_count=1), LIMITS)
    assert repeated.terminate and repeated.code == "REPEAT_CALL"


def test_fingerprint_is_stable_and_argument_sensitive():
    left = tool_fingerprint("asset_search", {"query": "a", "limit": 3})
    right = tool_fingerprint("asset_search", {"limit": 3, "query": "a"})
    assert left == right  # 参数键顺序不影响判定
    assert left != tool_fingerprint("asset_search", {"query": "b", "limit": 3})


def test_estimate_tokens_counts_cjk_and_latin():
    assert estimate_tokens("") == 0
    assert estimate_tokens("资产查询") == 4
    assert 1 <= estimate_tokens("asset_search") <= 4
