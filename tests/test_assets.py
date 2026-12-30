"""Validação estática dos artefatos SQL/YAML/Python do repositório."""

from __future__ import annotations

import json
import pathlib

import sqlglot
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_expected_repository_layout_exists():
    expected = [
        "README.md",
        "prd.md",
        "spec.md",
        "agents.md",
        "requirements.txt",
        "prompts/marketing_genie_prompts.md",
        "src/ingestao/00_landing_api_ingestion.py",
        "src/transformacao/01_bronze_layer.py",
        "src/transformacao/02_silver_layer.py",
        "src/transformacao/03_gold_layer.py",
        "src/app/04_marketing_agent_trusted_assets.sql",
        ".github/workflows/ingestao_api.yml",
    ]
    missing = [item for item in expected if not (ROOT / item).is_file()]
    assert missing == []


def test_trusted_asset_sql_parses_with_databricks_dialect():
    sql = (ROOT / "src/app/04_marketing_agent_trusted_assets.sql").read_text(encoding="utf-8")
    expressions = sqlglot.parse(sql, read="databricks")
    assert len(expressions) == 1
    ctes = [cte.alias for cte in expressions[0].find_all(sqlglot.exp.CTE)]
    assert ctes == ["spend", "acquired", "revenue"]


def test_workflow_yaml_has_schedule_and_manual_trigger():
    data = yaml.safe_load(
        (ROOT / ".github/workflows/ingestao_api.yml").read_text(encoding="utf-8")
    )
    triggers = data["on"] if "on" in data else data[True]
    assert "schedule" in triggers
    assert "workflow_dispatch" in triggers
    steps = data["jobs"]["ingerir-e-disparar"]["steps"]
    assert "mode" in triggers["workflow_dispatch"]["inputs"]
    assert any(
        "trigger_databricks_job.py" in str(step.get("run", "")) for step in steps
    )
    assert any(
        "00_landing_api_ingestion.py" in str(step.get("run", "")) for step in steps
    )


def test_internal_documents_are_ignored_and_example_is_versioned():
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert ".document/" in [line.strip() for line in gitignore]
    assert (ROOT / ".document.exemplo" / "README.md").is_file()


def test_parquet_optional_notebook_is_documented_and_serverless_friendly():
    notebook = ROOT / "src/extras/05_parquet_staging_export.py"
    text = notebook.read_text(encoding="utf-8")
    assert "# Databricks notebook source" in text
    assert "staging_clima" in text
    assert "export_gold" in text
    assert "parquet_staging" in text
    assert "parquet_export" in text
    assert "extra_parquet_staging_clima_diario" in text
    assert "spark._jvm" not in text
    assert "input_file_name" not in text
    runbook = (ROOT / "docs/runbook.md").read_text(encoding="utf-8")
    assert "05_parquet_staging_export.py" in runbook


def test_databricks_validation_pack_exists_and_is_indexed():
    guide = (ROOT / "databricks/README.md").read_text(encoding="utf-8")
    sql_files = sorted((ROOT / "databricks/validacao").glob("*.sql"))
    assert len(sql_files) == 6
    assert all(path.stat().st_size > 0 for path in sql_files)
    assert "Guia de validação" in guide
    assert "Time Travel" in guide
    assert "Parquet opcional" in guide
    presentation = (ROOT / "databricks/apresentacao.md").read_text(encoding="utf-8")
    assert "Roteiro de 8 minutos" in presentation
    assert "Versão de 5 minutos" in presentation
    assert "Perguntas prováveis" in presentation
    assert 'Fechamento "chave de ouro"' in presentation
    assert (ROOT / "databricks/prints/README.md").is_file()
    prints = sorted((ROOT / "databricks/prints").glob("*.png"))
    assert len(prints) == 8
    assert all(path.stat().st_size > 10000 for path in prints)
    assert "databricks/README.md" in (ROOT / "README.md").read_text(encoding="utf-8")


def test_genie_scope_guardrails_are_configured_and_validated():
    for filename, marker in (
        ("climate_genie_space_config.json", "ESCOPO E LIMITES:"),
        ("genie_space_config.json", "SCOPE AND LIMITS:"),
    ):
        config = json.loads(
            (ROOT / "docs/evidence" / filename).read_text(encoding="utf-8")
        )
        assert marker in json.dumps(config, ensure_ascii=False)
    summary = json.loads(
        (ROOT / "docs/evidence/genie_guardrails_validation.json").read_text(
            encoding="utf-8"
        )
    )
    assert summary["guardrails_all_refused"] is True
    assert summary["benchmark_after_guardrails"]["climate_all_expected_values_found"] is True
    assert summary["benchmark_after_guardrails"]["marketing_validator_all_passed"] is True


def test_python_sources_compile():
    import py_compile

    for source in (ROOT / "src").rglob("*.py"):
        py_compile.compile(str(source), doraise=True)
