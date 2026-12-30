#!/usr/bin/env python3
"""Valida as respostas do benchmark Genie contra os gabaritos do desafio.

Nao chama o Genie: le o JSON gerado por scripts/run_genie_benchmark.py e verifica
CAC, underperformers, gasto de 6 meses, churn e simulacao de campanhas custosas.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

EXPECTED_CAC = {
    "Newsletter Nurture": 40, "Brand Search": 71, "Re-engagement Emails": 90,
    "Product Webinar Series": 129, "Marketplace Listing": 172,
    "Reseller Referral Program": 219, "Generic Search": 321,
    "LinkedIn Sponsored Content": 385, "Facebook Lead Ads": 489,
    "Competitor Keywords": 892, "YouTube Pre-roll": 1483,
    "Virtual Industry Summit": 2714,
}
EXPECTED_CHURN = {
    "Newsletter Nurture": 24.6, "Brand Search": 21.0, "Re-engagement Emails": 20.0,
    "Product Webinar Series": 22.4, "Marketplace Listing": 26.5,
    "Reseller Referral Program": 20.7, "Generic Search": 17.0,
    "LinkedIn Sponsored Content": 18.1, "Facebook Lead Ads": 20.3,
    "Competitor Keywords": 24.1, "YouTube Pre-roll": 21.1,
    "Virtual Industry Summit": 12.1,
}
EXPECTED_UNDERPERFORMERS = {
    "Facebook Lead Ads": 1.39, "Competitor Keywords": 1.05,
    "YouTube Pre-roll": 0.84, "Virtual Industry Summit": 0.76,
}


def first_query(result: dict) -> dict:
    queries = result.get("queries") or []
    return queries[0] if queries else {}


def as_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def rows_as_dicts(query: dict) -> list[dict]:
    columns = query.get("columns") or []
    return [dict(zip(columns, row)) for row in (query.get("rows") or [])]


def lookup_float(row: dict, aliases: list[str], required_tokens: tuple[str, ...] = ()) -> float | None:
    """Busca um valor numerico por alias exato ou por tokens no nome da coluna."""
    normalized = {str(key).lower(): value for key, value in row.items()}
    for alias in aliases:
        value = as_float(normalized.get(alias.lower()))
        if value is not None:
            return value
    if required_tokens:
        for key, value in normalized.items():
            if all(token in key for token in required_tokens):
                number = as_float(value)
                if number is not None:
                    return number
    return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", default="docs/evidence/genie_benchmark_results.json")
    parser.add_argument("--output", default="docs/evidence/genie_benchmark_validation_summary.json")
    args = parser.parse_args()
    data = json.loads(Path(args.results).read_text(encoding="utf-8"))
    checks: dict[str, bool] = {}
    details: dict[str, object] = {}

    # Q1 - CAC
    q1 = first_query(data.get("q1", {}))
    rows = rows_as_dicts(q1)
    q1_cac = {}
    for row in rows:
        name = row.get("campaign_name") or row.get("campaign")
        if name:
            q1_cac[name] = lookup_float(row, ["cac", "customer_acquisition_cost", "acquisition_cost"])
    checks["q1_cac_12_campanhas"] = q1_cac == {k: float(v) for k, v in EXPECTED_CAC.items()}
    details["q1_cac"] = q1_cac

    # Q2 - underperformers (pode retornar apenas os 4 ou todos; aceitamos ambos)
    q2 = first_query(data.get("q2", {}))
    q2_rows = rows_as_dicts(q2)
    q2_map = {}
    for row in q2_rows:
        name = row.get("campaign_name") or row.get("campaign")
        value = lookup_float(row, ["return_on_spend", "ros", "roas", "return_spend"])
        if name and value is not None:
            q2_map[name] = value
    if len(q2_map) == 12:
        derived = {k: v for k, v in q2_map.items() if v < 1.5}
        checks["q2_underperformers"] = derived == {k: float(v) for k, v in EXPECTED_UNDERPERFORMERS.items()}
    else:
        checks["q2_underperformers"] = q2_map == {k: float(v) for k, v in EXPECTED_UNDERPERFORMERS.items()}
    details["q2_rows"] = q2_rows

    # Q3 - gasto ultimos 6 meses
    q3 = first_query(data.get("q3", {}))
    q3_rows = rows_as_dicts(q3)
    q3_value = None
    if q3_rows:
        q3_value = as_float(next(iter(q3_rows[0].values())))
    checks["q3_gasto_jul_dez_2025_449159"] = q3_value == 449_159.0
    details["q3_spend"] = q3_value

    # Q4 - churn
    q4 = first_query(data.get("q4", {}))
    q4_rows = rows_as_dicts(q4)
    q4_map = {}
    for row in q4_rows:
        name = row.get("campaign_name") or row.get("campaign")
        if name:
            q4_map[name] = lookup_float(
                row, ["churn_pct", "churn_rate", "churn_percentage", "cancellation_rate"]
            )
    checks["q4_churn_12_campanhas"] = q4_map == {k: float(v) for k, v in EXPECTED_CHURN.items()}
    details["q4_churn"] = q4_map

    # Q5 - simulacao de campanhas custosas
    q5 = first_query(data.get("q5", {}))
    q5_rows = rows_as_dicts(q5)
    q5_row = q5_rows[0] if q5_rows else {}
    saved_spend = lookup_float(
        q5_row,
        ["saved_spend_2025", "spend_saved_2025", "saved_spend", "spend_saved"],
        required_tokens=("spend", "sav"),
    )
    lost_customers = lookup_float(
        q5_row,
        ["lost_customers_2025", "customers_lost_2025", "lost_customers", "customers_lost"],
        required_tokens=("customer", "lost"),
    )
    checks["q5_saved_spend_551738"] = saved_spend == 551_738.0
    checks["q5_lost_customers_432"] = lost_customers == 432.0
    details["q5"] = q5_row

    all_passed = all(checks.values())
    summary = {"results_file": args.results, "checks": checks, "all_passed": all_passed, "details": details}
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    Path(args.output).write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "details"}, ensure_ascii=False, indent=2))
    print("Genie benchmark:", "PASS" if all_passed else "FAIL", f"({sum(checks.values())}/{len(checks)})")
    if not all_passed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
