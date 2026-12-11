"""(2026-12-11) lookup_new_names stores answers when no Gemini call errors (a local
Counter import made the no-error path crash after the calls, losing every answer)."""
import pandas as pd
import src.alt_manager_llm as m


def _run(monkeypatch, answers):
    sent = []
    monkeypatch.setenv("GEMINI_API_KEY", "x")
    monkeypatch.setattr(m, "_read", lambda sql, db: pd.DataFrame(
        [{"k": f"fund {i}", "name": f"FUND {i}", "section": "Hedge Fund", "plan": "P", "amt": 1.0}
         for i in range(len(answers))]))
    it = iter(answers)
    monkeypatch.setattr(m, "_ask", lambda *a: next(it))
    monkeypatch.setattr(m, "_vocab", lambda *a: {})
    monkeypatch.setattr(m, "_exec", lambda sql, db: sent.append(sql))
    monkeypatch.setenv("ALT_MANAGER_LLM_WORKERS", "1")
    return m.lookup_new_names("default", "plan_alternatives_history", ["A1"], 10), sent


def test_no_errors_stores_answers(monkeypatch):
    n, sent = _run(monkeypatch, [{"manager": "TCI Fund Management", "confidence": "HIGH", "evidence": "TCI manages it"}])
    assert n == 1 and len(sent) == 1 and "TCI Fund Management" in sent[0]


def test_errors_are_not_stored(monkeypatch):
    n, sent = _run(monkeypatch, [{"error": "429: quota"}, {"manager": "Windacre", "confidence": "HIGH", "evidence": "x"}])
    assert n == 1 and "Windacre" in sent[0]
