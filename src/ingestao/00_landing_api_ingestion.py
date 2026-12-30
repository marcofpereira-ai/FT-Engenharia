# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Ingestão Landing Open-Meteo → Volume do Unity Catalog
# MAGIC
# MAGIC Notebook Python parametrizado por widgets (`catalogo`, `schema`, `volume`,
# MAGIC `cities`, `start_date`, `end_date`, `run_id`). Também pode ser executado como
# MAGIC script (GitHub Actions / local) para o fallback de ingestão externa.

# COMMAND ----------

"""00 - Ingestao Landing da API Open-Meteo para o Volume do Unity Catalog.

Fluxo:
    API Open-Meteo (Geocoding + Forecast)
        -> arquivos JSON brutos (sem alterar o payload)
        -> Volume do Unity Catalog (ou diretorio local com --local-dir)

Modos de execucao:
    - Notebook no Databricks (widgets): grava diretamente no Volume e e executado como
      primeira tarefa do Workflow (Ingestao -> Bronze -> Silver -> Gold);
    - Script externo (GitHub Actions ou maquina local): envia a Files API e,
      opcionalmente, dispara o Job.

Exemplo local (sem gravar no Databricks):
    python src/ingestao/00_landing_api_ingestion.py \
        --local-dir ./landing_local \
        --cities "Sao Paulo,Manaus,Recife" \
        --run-id teste-local

Exemplo gravando no Volume + disparando o Job:
    DATABRICKS_HOST=https://<workspace> DATABRICKS_TOKEN=<pat> \
    DATABRICKS_JOB_ID=123456 \
    python src/ingestao/00_landing_api_ingestion.py
"""

from __future__ import annotations

import argparse
import builtins
import hashlib
import json
import logging
import os
import re
import sys
import time
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

LOGGER = logging.getLogger("landing_ingestion")
DBUTILS = globals().get("dbutils") or getattr(builtins, "dbutils", None)

GEOCODING_URL = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"

DAILY_VARIABLES = (
    "weather_code",
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "precipitation_sum",
    "rain_sum",
    "precipitation_hours",
    "wind_speed_10m_max",
)

# 18 cidades brasileiras que cobrem os fusos horarios usados no Brasil.
DEFAULT_CITIES = (
    "Sao Paulo",
    "Rio de Janeiro",
    "Brasilia",
    "Salvador",
    "Fortaleza",
    "Belo Horizonte",
    "Manaus",
    "Curitiba",
    "Recife",
    "Porto Alegre",
    "Belem",
    "Goiania",
    "Cuiaba",
    "Campo Grande",
    "Rio Branco",
    "Boa Vista",
    "Porto Velho",
    "Fernando de Noronha",
)

RETRY_STATUS = (429, 500, 502, 503, 504)
DEFAULT_CATALOG = "workspace"
DEFAULT_SCHEMA = "pipeline_medallion"
DEFAULT_VOLUME = "landing_raw_volume"
DEFAULT_LANDING_PREFIX = "landing"


class IngestionError(RuntimeError):
    """Erro de ingestao com contexto suficiente para diagnostico."""


class UploadError(IngestionError):
    """Erro ao gravar um arquivo no Volume do Unity Catalog."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class Location:
    """Resultado do geocoding usado para consultar o clima da cidade."""

    requested_name: str
    slug: str
    location_id: int
    resolved_name: str
    latitude: float
    longitude: float
    timezone: str


def configure_logging() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:  # pragma: no cover - depende do terminal
                pass
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def slugify(value: str) -> str:
    normalized = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    slug = re.sub(r"[^a-zA-Z0-9]+", "-", normalized).strip("-").lower()
    return slug or "cidade"


def sanitize_run_id(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", value.strip())
    return cleaned or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def normalize_host(host: str) -> str:
    host = host.strip().rstrip("/")
    if not host:
        raise IngestionError("DATABRICKS_HOST nao configurado.")
    if not host.startswith(("https://", "http://")):
        host = f"https://{host}"
    return host


def load_dotenv_if_present(path: str = ".env") -> None:
    """Carrega variaveis de um .env local sem sobrescrever o ambiente do runner."""
    env_file = Path(path)
    if not env_file.is_file():
        return
    for raw_line in env_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def build_session(max_retries: int) -> requests.Session:
    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=0.75,
        status_forcelist=RETRY_STATUS,
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "ft03-databricks-medallion/1.0"})
    return session


def get_json(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    timeout: float,
) -> tuple[requests.Response, dict[str, Any]]:
    """GET com validacao de status, JSON e mensagens sem credenciais."""
    try:
        response = session.get(url, params=params, timeout=(10, timeout))
    except requests.RequestException as exc:
        raise IngestionError(f"Falha de rede em GET {url}: {exc}") from exc

    if response.status_code != 200:
        snippet = response.text[:300].replace("\n", " ")
        raise IngestionError(
            f"GET {url} retornou HTTP {response.status_code}. Corpo: {snippet}"
        )

    try:
        payload = response.json()
    except ValueError as exc:
        raise IngestionError(f"Resposta de {url} nao e um JSON valido.") from exc

    if not isinstance(payload, dict):
        raise IngestionError(f"Resposta de {url} nao e um objeto JSON.")
    return response, payload


def fetch_geocoding(
    session: requests.Session,
    city: str,
    timeout: float,
) -> tuple[requests.Response, Location]:
    params = {
        "name": city,
        "count": 1,
        "language": "pt",
        "format": "json",
        "countryCode": "BR",
    }
    response, payload = get_json(session, GEOCODING_URL, params, timeout)
    results = payload.get("results") or []
    if not results:
        raise IngestionError(f"Cidade sem resultado no geocoding: {city!r}")

    result = results[0]
    missing = [
        field
        for field in ("id", "latitude", "longitude", "timezone")
        if result.get(field) in (None, "")
    ]
    if missing:
        raise IngestionError(f"Geocoding de {city!r} sem campos obrigatorios: {missing}")

    return response, Location(
        requested_name=city,
        slug=slugify(city),
        location_id=int(result["id"]),
        resolved_name=str(result.get("name") or city),
        latitude=float(result["latitude"]),
        longitude=float(result["longitude"]),
        timezone=str(result["timezone"]),
    )


def fetch_forecast(
    session: requests.Session,
    location: Location,
    start_date: str,
    end_date: str,
    timeout: float,
) -> requests.Response:
    params = {
        "latitude": location.latitude,
        "longitude": location.longitude,
        "start_date": start_date,
        "end_date": end_date,
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": location.timezone,
    }
    response, payload = get_json(session, FORECAST_URL, params, timeout)

    daily = payload.get("daily")
    if not isinstance(daily, dict):
        raise IngestionError(f"Resposta de forecast sem objeto 'daily' para {location.requested_name}.")

    time_values = daily.get("time")
    if not isinstance(time_values, list) or not time_values:
        raise IngestionError(f"Resposta de forecast sem serie 'daily.time' para {location.requested_name}.")

    for variable in DAILY_VARIABLES:
        values = daily.get(variable)
        if not isinstance(values, list):
            raise IngestionError(
                f"Resposta de forecast sem a variavel diaria {variable!r} para {location.requested_name}."
            )
        if len(values) != len(time_values):
            raise IngestionError(
                f"Serie {variable!r} com {len(values)} valores, esperado {len(time_values)} "
                f"para {location.requested_name}."
            )

    return response


def write_local(base_dir: Path, relative_path: str, content: bytes) -> str:
    target = base_dir / relative_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return str(target)


def upload_to_volume(
    host: str,
    token: str,
    catalog: str,
    schema: str,
    volume: str,
    landing_prefix: str,
    relative_path: str,
    content: bytes,
    timeout: float,
) -> tuple[str, int]:
    remote_path = f"/Volumes/{catalog}/{schema}/{volume}/{landing_prefix}/{relative_path}"
    url = f"{normalize_host(host)}/api/2.0/fs/files{remote_path}"
    try:
        response = requests.put(
            url,
            params={"overwrite": "true"},
            data=content,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/octet-stream",
            },
            timeout=(10, timeout),
        )
    except requests.RequestException as exc:
        raise UploadError(f"Falha de rede no upload de {remote_path}: {exc}") from exc

    if response.status_code not in (200, 201, 204):
        snippet = response.text[:300].replace("\n", " ")
        raise UploadError(
            f"Upload de {remote_path} retornou HTTP {response.status_code}. Corpo: {snippet}",
            status_code=response.status_code,
        )
    return remote_path, response.status_code


def trigger_databricks_job(
    host: str,
    token: str,
    job_id: str,
    run_id: str,
    timeout: float,
) -> None:
    url = f"{normalize_host(host)}/api/2.1/jobs/run-now"
    payload = {
        "job_id": int(job_id),
        "job_parameters": {
            "run_id": run_id,
            # A Landing ja foi enviada por este script; a tarefa 00 do Job
            # apenas valida o parametro e retorna sem repetir a ingestao.
            "executar_ingestao": "false",
        },
        "idempotency_token": f"ingestao-{run_id}"[:64],
    }
    try:
        response = requests.post(
            url,
            json=payload,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            timeout=(10, timeout),
        )
    except requests.RequestException as exc:
        raise IngestionError(f"Falha de rede ao disparar o Databricks Job {job_id}: {exc}") from exc

    if response.status_code != 200:
        snippet = response.text[:300].replace("\n", " ")
        raise IngestionError(
            f"POST /api/2.1/jobs/run-now retornou HTTP {response.status_code}. Corpo: {snippet}"
        )

    body = response.json()
    LOGGER.info(
        "Databricks Job %s disparado com sucesso. run_id=%s job_run_id=%s",
        job_id,
        run_id,
        body.get("run_id"),
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    today_utc = datetime.now(timezone.utc).date()
    default_end = today_utc - timedelta(days=1)
    default_start = default_end - timedelta(days=6)

    parser = argparse.ArgumentParser(
        description="Ingere dados brutos do Open-Meteo no Volume do Unity Catalog."
    )
    parser.add_argument("--catalog", default=os.getenv("DATABRICKS_CATALOG") or DEFAULT_CATALOG)
    parser.add_argument("--schema", default=os.getenv("DATABRICKS_SCHEMA") or DEFAULT_SCHEMA)
    parser.add_argument("--volume", default=os.getenv("DATABRICKS_VOLUME") or DEFAULT_VOLUME)
    parser.add_argument(
        "--landing-prefix",
        default=os.getenv("LANDING_PREFIX") or DEFAULT_LANDING_PREFIX,
        help="Prefixo dentro do Volume (default: landing).",
    )
    parser.add_argument(
        "--cities",
        default=os.getenv("OPEN_METEO_CITIES") or ",".join(DEFAULT_CITIES),
        help="Lista de cidades separadas por virgula.",
    )
    parser.add_argument("--start-date", default=default_start.isoformat(), help="YYYY-MM-DD")
    parser.add_argument("--end-date", default=default_end.isoformat(), help="YYYY-MM-DD")
    parser.add_argument(
        "--run-id",
        default=os.getenv("RUN_ID") or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
        help="Identificador da extracao; vira a particao extracao=<run_id>.",
    )
    parser.add_argument(
        "--executar-ingestao",
        choices=("true", "false"),
        default=os.getenv("EXECUTAR_INGESTAO", "true").lower(),
        help="No notebook, false apenas valida e retorna (Landing enviada externamente).",
    )
    parser.add_argument(
        "--local-dir",
        default=None,
        help="Grava em um diretorio local e nao envia para o Databricks.",
    )
    parser.add_argument(
        "--databricks-job-id",
        default=os.getenv("DATABRICKS_JOB_ID") or "",
        help="Job a disparar apos o upload. Se vazio, apenas registra aviso.",
    )
    parser.add_argument("--no-trigger", action="store_true", help="Nao dispara o Job.")
    parser.add_argument("--timeout", type=float, default=30.0, help="Timeout de leitura (segundos).")
    parser.add_argument("--max-retries", type=int, default=5, help="Tentativas para erros transitorios.")
    parser.add_argument(
        "--request-pause",
        type=float,
        default=0.15,
        help="Pausa (segundos) entre chamadas para ser gentil com a API publica.",
    )
    return parser.parse_args(argv)


def validate_args(args: argparse.Namespace) -> tuple[str, str]:
    try:
        start = date.fromisoformat(args.start_date)
        end = date.fromisoformat(args.end_date)
    except ValueError as exc:
        raise IngestionError("--start-date e --end-date devem estar no formato YYYY-MM-DD.") from exc
    if start > end:
        raise IngestionError("--start-date deve ser menor ou igual a --end-date.")
    if (end - start).days > 365:
        raise IngestionError("Janela maior que 365 dias nao e suportada por este fluxo.")

    cities = [c.strip() for c in args.cities.split(",") if c.strip()]
    if not cities:
        raise IngestionError("Informe ao menos uma cidade em --cities ou OPEN_METEO_CITIES.")
    args.cities = cities
    args.run_id = sanitize_run_id(args.run_id)
    args.start_date = start.isoformat()
    args.end_date = end.isoformat()
    return args.start_date, args.end_date


def parse_args_from_widgets() -> argparse.Namespace:
    """Le os parametros de widgets quando o arquivo roda como notebook no Databricks."""
    args = parse_args([])

    def widget(name: str, default: str) -> str:
        DBUTILS.widgets.text(name, str(default))
        value = DBUTILS.widgets.get(name)
        return value if value not in (None, "") else str(default)

    args.catalog = widget("catalogo", args.catalog)
    args.schema = widget("schema", args.schema)
    args.volume = widget("volume", args.volume)
    args.landing_prefix = widget("landing_prefix", args.landing_prefix)
    args.cities = widget("cities", args.cities)
    args.start_date = widget("start_date", args.start_date)
    args.end_date = widget("end_date", args.end_date)
    args.run_id = widget("run_id", args.run_id)
    args.executar_ingestao = widget("executar_ingestao", args.executar_ingestao)
    args.local_dir = None
    args.databricks_job_id = ""
    args.no_trigger = True
    return args


def write_volume_from_notebook(remote_path: str, content: bytes) -> str:
    """Grava bytes no Volume UC de dentro do notebook, com fallbacks compativeis."""
    try:
        DBUTILS.fs.put(remote_path, content.decode("utf-8"), overwrite=True)
        return remote_path
    except Exception:
        try:
            DBUTILS.fs.put("dbfs:" + remote_path, content.decode("utf-8"), overwrite=True)
            return remote_path
        except Exception:
            target = Path(remote_path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            return remote_path


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    load_dotenv_if_present()
    notebook_mode = DBUTILS is not None and argv is None
    args = parse_args_from_widgets() if notebook_mode else parse_args(argv)
    start_date, end_date = validate_args(args)

    if str(args.executar_ingestao).strip().lower() == "false":
        LOGGER.info(
            "executar_ingestao=false; ingestao Landing ignorada (dados ja enviados "
            "externamente). run_id=%s",
            args.run_id,
        )
        return 0

    local_mode = bool(args.local_dir)
    host = os.getenv("DATABRICKS_HOST", "").strip()
    token = os.getenv("DATABRICKS_TOKEN", "").strip()
    if not local_mode and not notebook_mode:
        if not host or not token:
            raise IngestionError(
                "DATABRICKS_HOST e DATABRICKS_TOKEN sao obrigatorios fora do modo --local-dir. "
                "Use --local-dir para uma execucao local sem upload."
            )
        host = normalize_host(host)
    elif host:
        host = normalize_host(host)

    extraction_ts = datetime.now(timezone.utc)
    partition = (
        f"ano={extraction_ts:%Y}/mes={extraction_ts:%m}/dia={extraction_ts:%d}/"
        f"extracao={args.run_id}"
    )

    LOGGER.info(
        "Iniciando ingestao. run_id=%s periodo=%s..%s cidades=%d modo=%s",
        args.run_id,
        start_date,
        end_date,
        len(args.cities),
        "local" if local_mode else ("databricks_notebook" if notebook_mode else "databricks_api"),
    )

    session = build_session(args.max_retries)
    local_base = Path(args.local_dir).resolve() if local_mode else None
    uploaded_files: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    location_ids_processed: set[int] = set()

    def persist(relative_path: str, content: bytes, entity: str, metadata: dict[str, Any]) -> None:
        digest = hashlib.sha256(content).hexdigest()
        entry: dict[str, Any] = {
            "entidade": entity,
            "arquivo": relative_path,
            "bytes": len(content),
            "sha256": digest,
            **metadata,
        }
        if local_mode:
            assert local_base is not None
            entry["caminho_destino"] = write_local(local_base, relative_path, content)
            entry["http_status"] = 200
        elif notebook_mode:
            remote_path = (
                f"/Volumes/{args.catalog}/{args.schema}/{args.volume}/"
                f"{args.landing_prefix}/{relative_path}"
            )
            entry["caminho_destino"] = write_volume_from_notebook(remote_path, content)
            entry["http_status"] = 200
        else:
            remote_path, status = upload_to_volume(
                host=host,
                token=token,
                catalog=args.catalog,
                schema=args.schema,
                volume=args.volume,
                landing_prefix=args.landing_prefix,
                relative_path=relative_path,
                content=content,
                timeout=args.timeout,
            )
            entry["caminho_destino"] = remote_path
            entry["http_status"] = status
        uploaded_files.append(entry)

    for index, city in enumerate(args.cities):
        slug = slugify(city)
        try:
            response_geo, location = fetch_geocoding(session, city, args.timeout)
            localidades_path = (
                f"entidade=localidades/{partition}/localidades_{slug}.json"
            )
            persist(
                localidades_path,
                response_geo.content,
                "localidades",
                {
                    "cidade_solicitada": city,
                    "cidade_resolvida": location.resolved_name,
                    "location_id": location.location_id,
                    "fuso_horario": location.timezone,
                    "http_status_api": response_geo.status_code,
                },
            )

            if location.location_id in location_ids_processed:
                LOGGER.info(
                    "Cidade %s resolveu para location_id=%s ja consultado; forecast ignorado.",
                    city,
                    location.location_id,
                )
                continue

            response_weather = fetch_forecast(
                session, location, start_date, end_date, args.timeout
            )
            clima_path = f"entidade=clima_diario/{partition}/clima_{location.location_id}.json"
            persist(
                clima_path,
                response_weather.content,
                "clima_diario",
                {
                    "cidade_solicitada": city,
                    "cidade_resolvida": location.resolved_name,
                    "location_id": location.location_id,
                    "fuso_horario": location.timezone,
                    "data_inicio": start_date,
                    "data_fim": end_date,
                    "http_status_api": response_weather.status_code,
                },
            )
            location_ids_processed.add(location.location_id)
            LOGGER.info(
                "[%d/%d] %s -> location_id=%s tz=%s",
                index + 1,
                len(args.cities),
                location.resolved_name,
                location.location_id,
                location.timezone,
            )
        except UploadError as exc:
            if exc.status_code in (401, 403):
                raise
            LOGGER.exception("Falha ao persistir dados de %s", city)
            failures.append({"cidade_solicitada": city, "erro": str(exc)})
        except IngestionError as exc:
            LOGGER.error("Falha ao ingerir %s: %s", city, exc)
            failures.append({"cidade_solicitada": city, "erro": str(exc)})
        except Exception as exc:  # pragma: no cover - rede/arquivo inesperado
            LOGGER.exception("Erro inesperado em %s", city)
            failures.append({"cidade_solicitada": city, "erro": f"{type(exc).__name__}: {exc}"})

        if args.request_pause > 0 and index < len(args.cities) - 1:
            time.sleep(args.request_pause)

    manifest = {
        "run_id": args.run_id,
        "gerado_em": datetime.now(timezone.utc).isoformat(),
        "particao": partition,
        "destino": {
            "tipo": "local" if local_mode else "unity_catalog_volume",
            "catalog": args.catalog,
            "schema": args.schema,
            "volume": args.volume,
            "landing_prefix": args.landing_prefix,
        },
        "periodo": {"data_inicio": start_date, "data_fim": end_date},
        "api": {
            "geocoding": GEOCODING_URL,
            "forecast": FORECAST_URL,
            "daily_variables": list(DAILY_VARIABLES),
        },
        "totais": {
            "arquivos_localidades": sum(1 for f in uploaded_files if f["entidade"] == "localidades"),
            "arquivos_clima_diario": sum(1 for f in uploaded_files if f["entidade"] == "clima_diario"),
            "bytes": sum(int(f["bytes"]) for f in uploaded_files),
            "falhas": len(failures),
        },
        "arquivos": uploaded_files,
        "falhas": failures,
    }

    manifest_relative = f"entidade=_controle/{partition}/manifesto.json"
    manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    try:
        persist(manifest_relative, manifest_bytes, "_controle", {})
    except IngestionError as exc:
        LOGGER.error("Falha ao persistir o manifesto: %s", exc)
        failures.append({"cidade_solicitada": None, "erro": f"manifesto: {exc}"})
        manifest["totais"]["falhas"] = len(failures)

    LOGGER.info(
        "Ingestao finalizada. arquivos_localidades=%d arquivos_clima_diario=%d bytes=%d falhas=%d",
        manifest["totais"]["arquivos_localidades"],
        manifest["totais"]["arquivos_clima_diario"],
        manifest["totais"]["bytes"],
        len(failures),
    )

    if failures:
        LOGGER.error("Execucao com %d falha(s); o Job NAO sera disparado.", len(failures))
        return 1

    if local_mode:
        LOGGER.info("Modo local: arquivos escritos em %s", local_base)
        return 0

    if notebook_mode:
        LOGGER.info("Modo notebook Databricks: arquivos gravados diretamente no Volume.")
        return 0

    if args.no_trigger:
        LOGGER.info("--no-trigger informado; Job nao disparado.")
        return 0

    if not args.databricks_job_id.strip():
        LOGGER.warning(
            "DATABRICKS_JOB_ID nao informado; upload concluido, mas o Job nao foi disparado."
        )
        return 0

    trigger_databricks_job(
        host=host,
        token=token,
        job_id=args.databricks_job_id,
        run_id=args.run_id,
        timeout=args.timeout,
    )
    return 0


if __name__ == "__main__" or DBUTILS is not None:
    try:
        _exit_code = main()
    except IngestionError as exc:
        LOGGER.error("%s", exc)
        if DBUTILS is not None:
            raise
        raise SystemExit(1)
    if DBUTILS is not None:
        if _exit_code != 0:
            raise RuntimeError("Ingestao falhou; verifique os logs acima.")
        print("Ingestao Landing concluida com sucesso.")
    else:
        raise SystemExit(_exit_code)
