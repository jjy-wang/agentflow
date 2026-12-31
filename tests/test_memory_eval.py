from agentflow.memory.evaluate import build_cases, evaluate, run_eval


def test_windowed_candidate_set_improves_recall():
    result = run_eval()
    naive = result["naive"]
    windowed = result["windowed"]

    assert windowed["recall@5"] > naive["recall@5"]
    assert windowed["precision@5"] >= naive["precision@5"]
    assert windowed["recall@5"] <= 1.0


def test_eval_is_reproducible():
    first = run_eval()
    second = run_eval()
    assert first == second


def test_evaluate_respects_top_k_bound():
    cases = build_cases()
    for multiplier in (1, 3):
        result = evaluate(multiplier, cases)
        assert 0.0 <= result["precision@5"] <= 1.0
        assert 0.0 <= result["recall@5"] <= 1.0
