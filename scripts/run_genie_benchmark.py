#!/usr/bin/env python3
"""Executa as 5 perguntas do benchmark Genie em conversas novas e salva as evidências.

Uso:
    python scripts/run_genie_benchmark.py --space-id <id> \
        --output docs/evidence/genie_benchmark_results.json

Requer DATABRICKS_HOST e DATABRICKS_TOKEN no ambiente ou em .env.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

QUESTIONS = [
    "What is the customer acquisition cost for each campaign?",
    "Which campaigns are underperforming?",
    "How much did we spend on marketing over the last 6 months?",
    "Which campaigns bring in customers who cancel the most?",
    "If we stopped every costly campaign, how much would we save in 2025, and how many customers who signed up in 2025 would we lose?",
]


def load_dotenv_if_present(path: str = ".env") -> None:
    env_file = Path(path)
    if not env_file.is_file():
        return
    for raw_line in env_file.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def ask(host: str, headers: dict[str, str], space_id: str, question: str) -> dict:
    response = requests.post(
        f"{host}/api/2.0/genie/spaces/{space_id}/start-conversation",
        headers=headers,
        json={"content": question},
        timeout=60,
    )
    if response.status_code != 200:
        return {"question": question, "error": f"start HTTP {response.status_code}: {response.text[:500]}"}
    started = response.json()
    conversation_id = started.get("conversation_id")
    message_id = started.get("message_id")
    message = None
    for _ in range(80):
        poll = requests.get(
            f"{host}/api/2.0/genie/spaces/{space_id}/conversations/{conversation_id}/messages/{message_id}",
            headers=headers,
            timeout=60,
        )
        if poll.status_code != 200:
            return {
                "question": question,
                "conversation_id": conversation_id,
                "error": f"message HTTP {poll.status_code}: {poll.text[:500]}",
            }
        message = poll.json()
        if message.get("status") in ("COMPLETED", "FAILED"):
            break
        time.sleep(3)

    result = {
        "question": question,
        "conversation_id": conversation_id,
        "message_id": message_id,
        "status": (message or {}).get("status", "TIMEOUT"),
    }
    texts = []
    queries = []
    for attachment in (message or {}).get("attachments", []):
        if "text" in attachment:
            texts.append(attachment["text"].get("content", ""))
        if "query" in attachment:
            query = attachment["query"]
            query_record = {
                "sql": query.get("query"),
                "description": query.get("description"),
                "row_count": query.get("query_result_metadata", {}).get("row_count"),
                "statement_id": query.get("statement_id"),
            }
            statement_id = query.get("statement_id")
            if statement_id:
                statement = requests.get(
                    f"{host}/api/2.0/sql/statements/{statement_id}", headers=headers, timeout=60
                )
                if statement.status_code == 200:
                    body = statement.json()
                    query_record["columns"] = [
                        column.get("name")
                        for column in body.get("manifest", {}).get("schema", {}).get("columns", [])
                    ]
                    query_record["rows"] = body.get("result", {}).get("data_array", []) or []
            queries.append(query_record)
    result["answer_text"] = "\n\n".join(texts)
    result["queries"] = queries
    return result


def main() -> None:
    load_dotenv_if_present()
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--space-id", default=os.getenv("GENIE_SPACE_ID", ""))
    parser.add_argument("--output", default="docs/evidence/genie_benchmark_results.json")
    parser.add_argument(
        "--questions-file",
        default="",
        help="JSON com lista de perguntas; vazio usa as 5 perguntas do Marketing Genie.",
    )
    args = parser.parse_args()
    if not args.space_id:
        raise SystemExit("Informe --space-id ou GENIE_SPACE_ID no .env")
    host = (os.getenv("DATABRICKS_HOST") or "").rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN")
    if not host or not token:
        raise SystemExit("DATABRICKS_HOST e DATABRICKS_TOKEN sao obrigatorios")
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    questions = QUESTIONS
    if args.questions_file:
        questions = json.loads(Path(args.questions_file).read_text(encoding="utf-8"))

    results: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = {
            executor.submit(ask, host, headers, args.space_id, question): index
            for index, question in enumerate(questions, 1)
        }
        for future in as_completed(futures):
            index = futures[future]
            result = future.result()
            results[f"q{index}"] = result
            print(f"Q{index} [{result.get('status', result.get('error'))}]")
            print((result.get("answer_text") or result.get("error", ""))[:900])
            print("-" * 80)

    ordered = {f"q{index}": results[f"q{index}"] for index in range(1, len(questions) + 1)}
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(ordered, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Benchmark salvo em {output_path}")


if __name__ == "__main__":
    main()
