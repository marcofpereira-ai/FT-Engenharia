"""Testes rápidos (sem rede e sem Spark) da ingestão Landing."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]


def load_landing_module():
    path = ROOT / "src" / "ingestao" / "00_landing_api_ingestion.py"
    spec = importlib.util.spec_from_file_location("landing_ingestion", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["landing_ingestion"] = module
    spec.loader.exec_module(module)
    return module


landing = load_landing_module()


def test_slugify_removes_accents_and_spaces():
    assert landing.slugify("São Paulo") == "sao-paulo"
    assert landing.slugify("Fernando de Noronha") == "fernando-de-noronha"


def test_sanitize_run_id():
    assert landing.sanitize_run_id("123/2026 abc") == "123_2026_abc"
    assert landing.sanitize_run_id("   ") != ""


def test_load_dotenv_does_not_override_environment(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "OPEN_METEO_CITIES=Sao Paulo,Manaus\n"
        "DATABRICKS_SCHEMA=from_file\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DATABRICKS_SCHEMA", "from_environment")
    landing.load_dotenv_if_present(str(env_file))
    import os

    assert os.environ["DATABRICKS_SCHEMA"] == "from_environment"
    assert os.environ["OPEN_METEO_CITIES"] == "Sao Paulo,Manaus"


def test_upload_to_volume_builds_files_api_url():
    response = MagicMock(status_code=200, text="")
    with patch.object(landing.requests, "put", return_value=response) as put:
        path, status = landing.upload_to_volume(
            host="https://example.cloud.databricks.com/",
            token="tok",
            catalog="workspace",
            schema="pipeline_medallion",
            volume="landing_raw_volume",
            landing_prefix="landing",
            relative_path="entidade=localidades/ano=2026/mes=12/dia=30/extracao=run-1/localidades_sao-paulo.json",
            content=b'{"results": []}',
            timeout=30,
        )

    assert path == (
        "/Volumes/workspace/pipeline_medallion/landing_raw_volume/landing/"
        "entidade=localidades/ano=2026/mes=12/dia=30/extracao=run-1/localidades_sao-paulo.json"
    )
    assert status == 200
    args, kwargs = put.call_args
    assert args[0] == "https://example.cloud.databricks.com/api/2.0/fs/files" + path
    assert kwargs["params"] == {"overwrite": "true"}
    assert kwargs["headers"]["Authorization"] == "Bearer tok"


def test_cli_accepts_executar_ingestao_false():
    args = landing.parse_args(["--executar-ingestao", "false"])
    assert args.executar_ingestao == "false"


def test_trigger_job_sends_run_id_and_skips_internal_ingestion():
    response = MagicMock(status_code=200)
    response.json.return_value = {"run_id": 999}
    with patch.object(landing.requests, "post", return_value=response) as post:
        landing.trigger_databricks_job(
            host="https://example.cloud.databricks.com",
            token="tok",
            job_id="12345",
            run_id="run-1",
            timeout=30,
        )

    args, kwargs = post.call_args
    assert args[0].endswith("/api/2.1/jobs/run-now")
    assert kwargs["json"]["job_id"] == 12345
    assert kwargs["json"]["job_parameters"] == {
        "run_id": "run-1",
        "executar_ingestao": "false",
    }
    assert kwargs["json"]["idempotency_token"] == "ingestao-run-1"
    assert kwargs["headers"]["Authorization"] == "Bearer tok"
