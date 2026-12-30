"""Dispara o Databricks Job oficial a partir do GitHub Actions (ou localmente).

O modo agendado do workflow usa este script para chamar
``POST /api/2.1/jobs/run-now`` no Job de 4 tarefas
(Ingestao -> Bronze -> Silver -> Gold). Nenhum dado e ingerido no runner do GitHub
nesse modo: a tarefa 00 do Job executa a ingestao dentro do Databricks.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

TERMINAL_STATES = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR", "BLOCKED"}


def load_dotenv_if_present(path: str = ".env") -> None:
    """Carrega .env local sem sobrescrever variaveis do runner."""
    env_file = Path(path)
    if not env_file.is_file():
        return
    for raw in env_file.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def normalize_host(host: str) -> str:
    host = host.strip().rstrip("/")
    if not host:
        raise RuntimeError("DATABRICKS_HOST nao configurado.")
    if not host.startswith(("https://", "http://")):
        host = f"https://{host}"
    return host


def build_run_now_payload(
    job_id: str | int,
    run_id: str,
    executar_ingestao: str | None = None,
) -> dict:
    parameters = {"run_id": run_id}
    if executar_ingestao is not None:
        parameters["executar_ingestao"] = executar_ingestao
    return {
        "job_id": int(job_id),
        "job_parameters": parameters,
        "idempotency_token": f"github-{run_id}"[:64],
    }


def trigger_run(
    host: str,
    token: str,
    payload: dict,
    timeout: float = 30.0,
) -> dict:
    response = requests.post(
        f"{host}/api/2.1/jobs/run-now",
        json=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        timeout=(10, timeout),
    )
    if response.status_code != 200:
        snippet = response.text[:300].replace("\n", " ")
        raise RuntimeError(
            f"POST /api/2.1/jobs/run-now retornou HTTP {response.status_code}: {snippet}"
        )
    body = response.json()
    if "run_id" not in body:
        raise RuntimeError(f"Resposta sem run_id: {body}")
    return body


def get_run(host: str, token: str, run_id: int, timeout: float = 30.0) -> dict:
    response = requests.get(
        f"{host}/api/2.1/jobs/runs/get",
        params={"run_id": run_id},
        headers={"Authorization": f"Bearer {token}"},
        timeout=(10, timeout),
    )
    if response.status_code != 200:
        snippet = response.text[:300].replace("\n", " ")
        raise RuntimeError(
            f"GET /api/2.1/jobs/runs/get retornou HTTP {response.status_code}: {snippet}"
        )
    return response.json()


def wait_for_run(
    host: str,
    token: str,
    run_id: int,
    poll_interval: float = 10.0,
    timeout_minutes: float = 30.0,
) -> dict:
    """Aguarda o run terminar; retorna o run quando SUCCESS, senao levanta erro."""
    deadline = time.monotonic() + timeout_minutes * 60
    previous = ""
    while True:
        run = get_run(host, token, run_id)
        state = run.get("state", {})
        tasks = [
            (
                task.get("task_key"),
                task.get("state", {}).get("life_cycle_state"),
                task.get("state", {}).get("result_state"),
            )
            for task in run.get("tasks", [])
        ]
        current = json.dumps(
            {
                "run": [state.get("life_cycle_state"), state.get("result_state")],
                "tasks": tasks,
            },
            ensure_ascii=False,
        )
        if current != previous:
            print(time.strftime("%H:%M:%S"), current, flush=True)
            previous = current

        life_cycle = state.get("life_cycle_state")
        if life_cycle in TERMINAL_STATES:
            if life_cycle == "TERMINATED" and state.get("result_state") == "SUCCESS":
                return run
            raise RuntimeError(
                f"Run {run_id} terminou com life_cycle_state={life_cycle} "
                f"result_state={state.get('result_state')}: {state.get('state_message', '')}"
            )
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Timeout de {timeout_minutes} min aguardando o run {run_id}."
            )
        time.sleep(poll_interval)


def main(argv: list[str] | None = None) -> int:
    load_dotenv_if_present()
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--job-id",
        default=os.getenv("DATABRICKS_JOB_ID", ""),
        help="Job oficial; default vem de DATABRICKS_JOB_ID.",
    )
    parser.add_argument(
        "--run-id",
        default=os.getenv("RUN_ID", ""),
        help="Identificador da extracao; vazio gera gh-<timestamp UTC>.",
    )
    parser.add_argument(
        "--executar-ingestao",
        choices=("true", "false"),
        default=None,
        help="Omitido usa o default do Job (true). false pula a ingestao interna.",
    )
    parser.add_argument("--wait", action="store_true", help="Aguarda o run terminar.")
    parser.add_argument("--timeout-minutes", type=float, default=30.0)
    parser.add_argument("--poll-interval", type=float, default=10.0)
    args = parser.parse_args(argv)

    host_raw = os.getenv("DATABRICKS_HOST", "")
    token = os.getenv("DATABRICKS_TOKEN", "")
    if not host_raw or not token:
        raise RuntimeError("DATABRICKS_HOST e DATABRICKS_TOKEN sao obrigatorios.")
    if not args.job_id:
        raise RuntimeError("Informe --job-id ou DATABRICKS_JOB_ID.")
    host = normalize_host(host_raw)
    run_id = args.run_id or datetime.now(timezone.utc).strftime("gh-%Y%m%dT%H%M%SZ")

    payload = build_run_now_payload(
        args.job_id,
        run_id,
        executar_ingestao=args.executar_ingestao,
    )
    body = trigger_run(host, token, payload)
    job_run_id = int(body["run_id"])
    print(f"Job {args.job_id} disparado. run_id={run_id} job_run_id={job_run_id}")

    if not args.wait:
        return 0

    run = wait_for_run(
        host,
        token,
        job_run_id,
        poll_interval=args.poll_interval,
        timeout_minutes=args.timeout_minutes,
    )
    print(f"Run {job_run_id} SUCCESS. {run.get('run_page_url', '')}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as exc:
        print(f"ERRO: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
