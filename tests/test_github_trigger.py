"""Testes do acionador do Job oficial usado pelo GitHub Actions."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_script(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


trigger = load_script(
    "trigger_databricks_job",
    ROOT / "scripts/trigger_databricks_job.py",
)


def test_build_run_now_payload_defaults_to_internal_ingestion():
    payload = trigger.build_run_now_payload("12345", "gh-1-1")
    assert payload["job_id"] == 12345
    assert payload["job_parameters"] == {"run_id": "gh-1-1"}
    assert payload["idempotency_token"] == "github-gh-1-1"


def test_build_run_now_payload_can_skip_internal_ingestion():
    payload = trigger.build_run_now_payload("12345", "run-1", "false")
    assert payload["job_parameters"] == {
        "run_id": "run-1",
        "executar_ingestao": "false",
    }


def test_wait_for_run_returns_success(monkeypatch):
    responses = [
        {"state": {"life_cycle_state": "RUNNING"}, "tasks": []},
        {
            "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"},
            "tasks": [],
            "run_page_url": "https://example/#job/1/run/2",
        },
    ]
    monkeypatch.setattr(trigger, "get_run", lambda *args, **kwargs: responses.pop(0))
    monkeypatch.setattr(trigger.time, "sleep", lambda seconds: None)
    run = trigger.wait_for_run("https://example", "tok", 2)
    assert run["state"]["result_state"] == "SUCCESS"
