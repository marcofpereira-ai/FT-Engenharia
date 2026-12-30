"""Testes rápidos das ferramentas de migração/benchmark do Genie."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def load_script(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


replace = load_script("replace_subscription_demo", ROOT / "scripts/replace_subscription_demo.py")
benchmark = load_script("run_genie_benchmark", ROOT / "scripts/run_genie_benchmark.py")
validate = load_script("validate_genie_benchmark", ROOT / "scripts/validate_genie_benchmark.py")


def test_benchmark_has_five_questions():
    assert len(benchmark.QUESTIONS) == 5
    assert benchmark.QUESTIONS[0].startswith("What is the customer acquisition cost")
    assert benchmark.QUESTIONS[4].startswith("If we stopped every costly campaign")


def test_climate_questions_file_has_five_questions():
    questions = json.loads(
        (ROOT / "docs/evidence/climate_genie_questions.json").read_text(encoding="utf-8")
    )
    assert len(questions) == 5
    assert all(isinstance(question, str) and question.strip() for question in questions)


def test_expected_gabaritos_have_twelve_campaigns():
    assert len(replace.EXPECTED_CAC) == 12
    assert len(replace.EXPECTED_CHURN) == 12
    assert replace.EXPECTED_CAC["Virtual Industry Summit"] == 2714
    assert replace.EXPECTED_CHURN["Marketplace Listing"] == 26.5
    assert validate.EXPECTED_UNDERPERFORMERS["YouTube Pre-roll"] == 0.84


def test_build_create_sql_mentions_target_and_read_files():
    sql = replace.build_create_sql(
        "workspace.subscription_demo",
        "campaigns",
        "/Volumes/catalog/schema/volume/official",
        "campaigns.csv",
        "csv",
    )
    assert "CREATE OR REPLACE TABLE workspace.subscription_demo.campaigns" in sql
    assert "read_files('/Volumes/catalog/schema/volume/official/campaigns.csv'" in sql
    assert "format => 'csv'" in sql and "header => true" in sql


def test_find_source_files_accepts_csv_parquet_json(tmp_path):
    for table in replace.TABLES:
        extension = ".parquet" if table == "campaigns" else ".csv"
        (tmp_path / f"{table}{extension}").write_text("x", encoding="utf-8")
    found = replace.find_source_files(tmp_path)
    assert found["campaigns"][1] == "parquet"
    assert found["campaign_spend"][1] == "csv"
    assert set(found) == set(replace.TABLES)
