#!/usr/bin/env python3
"""Gera o dataset SINTETICO do projeto Harbourlight (workspace.subscription_demo).

AVISO: estes dados NAO sao o dataset oficial do curso. Eles sao gerados de forma
deterministica para reproduzir os gabaritos do exercicio de Marketing Genie
(CAC, Return on Spend, Churn, gasto de jul-dez/2025, campanhas custosas e clientes
adquiridos em 2025). Use apenas como fallback de demonstracao/validacao.
"""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path


@dataclass(frozen=True)
class CampaignSpec:
    campaign_id: int
    campaign_name: str
    channel: str
    cac: int
    churn_pct: float
    customers_total: int
    customers_2025: int
    spend_2025: int
    return_on_spend: float


CAMPAIGNS = (
    CampaignSpec(1, "Newsletter Nurture", "Email", 40, 24.6, 500, 301, 10_000, 2.00),
    CampaignSpec(2, "Brand Search", "Paid Search", 71, 21.0, 100, 100, 5_000, 2.00),
    CampaignSpec(3, "Re-engagement Emails", "Email", 90, 20.0, 5, 5, 450, 2.00),
    CampaignSpec(4, "Product Webinar Series", "Events", 129, 22.4, 125, 125, 12_000, 2.00),
    CampaignSpec(5, "Marketplace Listing", "Partner", 172, 26.5, 200, 180, 20_000, 2.00),
    CampaignSpec(6, "Reseller Referral Program", "Partner", 219, 20.7, 1_000, 300, 60_000, 2.00),
    CampaignSpec(7, "Generic Search", "Paid Search", 321, 17.0, 100, 100, 20_000, 2.00),
    CampaignSpec(8, "LinkedIn Sponsored Content", "Social Media", 385, 18.1, 1_000, 300, 75_000, 2.00),
    CampaignSpec(9, "Facebook Lead Ads", "Social Media", 489, 20.3, 1_000, 300, 95_790, 1.39),
    CampaignSpec(10, "Competitor Keywords", "Paid Search", 892, 24.1, 1_000, 190, 157_068, 1.05),
    CampaignSpec(11, "YouTube Pre-roll", "Social Media", 1_483, 21.1, 1_000, 152, 191_347, 0.84),
    CampaignSpec(12, "Virtual Industry Summit", "Events", 2_714, 12.1, 1_000, 90, 203_323, 0.76),
)

TARGET_2025_SPEND = 849_978
TARGET_2025_CUSTOMERS = 2_143
TARGET_H2_2025_SPEND = 449_159
SYNTHETIC_NOTE = (
    "DADOS SINTETICOS DE DEMONSTRACAO (nao oficial do curso). Calibrados para "
    "reproduzir os gabaritos do exercicio Marketing Genie/Harbourlight."
)


def split_int(total: int, weights: list[int] | list[float]) -> list[int]:
    """Divide um inteiro proporcionalmente aos pesos, com soma exata."""
    if total == 0:
        return [0 for _ in weights]
    weight_sum = sum(weights)
    if weight_sum <= 0:
        raise ValueError("weights must sum to a positive number")
    raw = [total * w / weight_sum for w in weights]
    result = [int(x) for x in raw]
    remainder = total - sum(result)
    order = sorted(range(len(raw)), key=lambda i: raw[i] - result[i], reverse=True)
    for i in order[:remainder]:
        result[i] += 1
    return result


def month_starts(year: int) -> list[date]:
    return [date(year, month, 1) for month in range(1, 13)]


def signup_date(year: int, index: int) -> date:
    month = (index % 12) + 1
    day = ((index * 7) % 27) + 1
    return date(year, month, day)


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def build_dataset() -> tuple[dict[str, list[dict]], dict[str, list[str]], dict]:
    tables: dict[str, list[dict]] = {}
    columns: dict[str, list[str]] = {}
    totals = {c.campaign_id: c.cac * c.customers_total for c in CAMPAIGNS}

    assert sum(c.spend_2025 for c in CAMPAIGNS) == TARGET_2025_SPEND
    assert sum(c.customers_2025 for c in CAMPAIGNS) == TARGET_2025_CUSTOMERS
    h2_by_campaign = split_int(
        TARGET_H2_2025_SPEND, [c.spend_2025 for c in CAMPAIGNS]
    )
    assert sum(h2_by_campaign) == TARGET_H2_2025_SPEND

    campaigns_rows = [
        {"campaign_id": c.campaign_id, "campaign_name": c.campaign_name, "channel": c.channel}
        for c in CAMPAIGNS
    ]
    tables["campaigns"] = campaigns_rows
    columns["campaigns"] = ["campaign_id", "campaign_name", "channel"]

    spend_rows: list[dict] = []
    weights_2024 = [0.07, 0.075, 0.08, 0.085, 0.09, 0.09, 0.085, 0.09, 0.085, 0.085, 0.08, 0.085]
    weights_h1 = [0.15, 0.16, 0.17, 0.17, 0.17, 0.18]
    weights_h2 = [0.15, 0.16, 0.17, 0.17, 0.17, 0.18]
    for c, h2_total in zip(CAMPAIGNS, h2_by_campaign):
        h1_total = c.spend_2025 - h2_total
        spend_2024 = totals[c.campaign_id] - c.spend_2025
        assert spend_2024 >= 0 and h1_total >= 0
        amounts = {
            2024: split_int(spend_2024, weights_2024),
            2025: split_int(h1_total, weights_h1) + split_int(h2_total, weights_h2),
        }
        cpl = 12 + (c.cac % 60)
        for year in (2024, 2025):
            for month_index, amount in enumerate(amounts[year]):
                month = month_starts(year)[month_index]
                if amount > 0:
                    factor = 0.85 + (((month_index + 1) * 7 + c.campaign_id * 3) % 10) / 30
                    leads = max(1, round(amount / cpl * factor))
                    clicks = max(1, round(leads * 1.6))
                    impressions = max(1, round(clicks * 55))
                else:
                    leads = clicks = impressions = 0
                spend_rows.append(
                    {
                        "campaign_id": c.campaign_id,
                        "spend": amount,
                        "leads": leads,
                        "impressions": impressions,
                        "clicks": clicks,
                        "month": month.isoformat(),
                    }
                )
    tables["campaign_spend"] = spend_rows
    columns["campaign_spend"] = ["campaign_id", "spend", "leads", "impressions", "clicks", "month"]

    customers_rows: list[dict] = []
    subscriptions_rows: list[dict] = []
    invoices_rows: list[dict] = []
    next_customer_id = 100_001
    next_subscription_id = 500_001
    next_invoice_id = 900_001
    cancelled_ids: set[int] = set()
    campaign_customer_ids: dict[int, list[int]] = {}

    for c in CAMPAIGNS:
        customers_2025 = c.customers_2025
        customers_2024 = c.customers_total - customers_2025
        assert customers_2024 >= 0
        ids_this_campaign: list[int] = []
        cohort_plan = [(2024, customers_2024), (2025, customers_2025)]
        for year, count in cohort_plan:
            for idx in range(count):
                customer_id = next_customer_id
                next_customer_id += 1
                signed = signup_date(year, idx)
                ids_this_campaign.append(customer_id)
                customers_rows.append(
                    {
                        "customer_id": customer_id,
                        "campaign_id": c.campaign_id,
                        "signup_date": signed.isoformat(),
                        "acquisition_channel": c.channel,
                    }
                )
        campaign_customer_ids[c.campaign_id] = ids_this_campaign
        cancelled_count = round(c.churn_pct * c.customers_total / 100)
        assert round(100.0 * cancelled_count / c.customers_total, 1) == c.churn_pct
        for idx, customer_id in enumerate(ids_this_campaign):
            cancelled = idx < cancelled_count
            row = next(r for r in customers_rows if r["customer_id"] == customer_id)
            start = date.fromisoformat(row["signup_date"])
            cancel_date = ""
            if cancelled:
                cancelled_ids.add(customer_id)
                cancel_date = min(start + timedelta(days=30 + (idx * 13) % 330), date(2025, 12, 31)).isoformat()
            subscriptions_rows.append(
                {
                    "subscription_id": next_subscription_id,
                    "customer_id": customer_id,
                    "status": "cancelled" if cancelled else "active",
                    "start_date": start.isoformat(),
                    "cancel_date": cancel_date,
                }
            )
            next_subscription_id += 1

        revenue = round(totals[c.campaign_id] * c.return_on_spend)
        amounts = split_int(revenue, [1] * len(ids_this_campaign))
        for customer_id, amount in zip(ids_this_campaign, amounts):
            row = next(r for r in customers_rows if r["customer_id"] == customer_id)
            start = date.fromisoformat(row["signup_date"])
            invoice_date = min(start + timedelta(days=20), date(2025, 12, 31))
            invoices_rows.append(
                {
                    "invoice_id": next_invoice_id,
                    "customer_id": customer_id,
                    "invoice_date": invoice_date.isoformat(),
                    "net_amount": amount,
                    "payment_status": "paid",
                }
            )
            next_invoice_id += 1

    # Clientes organicos: campaign_id nulo, sem gasto de marketing associado.
    for year, count in ((2024, 100), (2025, 100)):
        for idx in range(count):
            customer_id = next_customer_id
            next_customer_id += 1
            signed = signup_date(year, idx)
            customers_rows.append(
                {
                    "customer_id": customer_id,
                    "campaign_id": "",
                    "signup_date": signed.isoformat(),
                    "acquisition_channel": "Organic Search",
                }
            )
            cancelled = idx % 10 == 0
            if cancelled:
                cancelled_ids.add(customer_id)
            subscriptions_rows.append(
                {
                    "subscription_id": next_subscription_id,
                    "customer_id": customer_id,
                    "status": "cancelled" if cancelled else "active",
                    "start_date": signed.isoformat(),
                    "cancel_date": (
                        min(signed + timedelta(days=120), date(2025, 12, 31)).isoformat()
                        if cancelled
                        else ""
                    ),
                }
            )
            next_subscription_id += 1
            invoices_rows.append(
                {
                    "invoice_id": next_invoice_id,
                    "customer_id": customer_id,
                    "invoice_date": min(signed + timedelta(days=20), date(2025, 12, 31)).isoformat(),
                    "net_amount": 150,
                    "payment_status": "paid",
                }
            )
            next_invoice_id += 1

    tables["customers_clean"] = customers_rows
    columns["customers_clean"] = ["customer_id", "campaign_id", "signup_date", "acquisition_channel"]
    tables["subscriptions"] = subscriptions_rows
    columns["subscriptions"] = ["subscription_id", "customer_id", "status", "start_date", "cancel_date"]
    tables["invoices_clean"] = invoices_rows
    columns["invoices_clean"] = ["invoice_id", "customer_id", "invoice_date", "net_amount", "payment_status"]

    # Validacao interna dos gabaritos
    by_campaign_spend: dict[int, int] = {}
    for row in spend_rows:
        by_campaign_spend[row["campaign_id"]] = by_campaign_spend.get(row["campaign_id"], 0) + row["spend"]
    by_campaign_customers: dict[int, int] = {}
    by_campaign_cancelled: dict[int, int] = {}
    for c in CAMPAIGNS:
        ids = campaign_customer_ids[c.campaign_id]
        by_campaign_customers[c.campaign_id] = len(ids)
        by_campaign_cancelled[c.campaign_id] = len([i for i in ids if i in cancelled_ids])
    by_campaign_revenue: dict[int, int] = {}
    customer_to_campaign = {r["customer_id"]: r["campaign_id"] for r in customers_rows}
    for row in invoices_rows:
        cid = customer_to_campaign[row["customer_id"]]
        if cid != "":
            by_campaign_revenue[int(cid)] = by_campaign_revenue.get(int(cid), 0) + row["net_amount"]
    for c in CAMPAIGNS:
        assert by_campaign_spend[c.campaign_id] == c.cac * c.customers_total
        assert round(by_campaign_spend[c.campaign_id] / by_campaign_customers[c.campaign_id], 0) == c.cac
        assert round(by_campaign_revenue[c.campaign_id] / by_campaign_spend[c.campaign_id], 2) == c.return_on_spend
        assert round(100.0 * by_campaign_cancelled[c.campaign_id] / by_campaign_customers[c.campaign_id], 1) == c.churn_pct

    spend_2025 = sum(row["spend"] for row in spend_rows if row["month"] >= "2025-01-01")
    h2_2025 = sum(row["spend"] for row in spend_rows if row["month"] >= "2025-07-01")
    customers_2025 = sum(
        1 for r in customers_rows
        if r["campaign_id"] != "" and "2025-01-01" <= r["signup_date"] <= "2025-12-31"
    )
    costly_ids = {c.campaign_id for c in CAMPAIGNS if c.cac > 800}
    costly_spend_2025 = sum(
        row["spend"] for row in spend_rows
        if row["campaign_id"] in costly_ids and row["month"] >= "2025-01-01"
    )
    costly_customers_2025 = sum(
        1 for r in customers_rows
        if r["campaign_id"] != "" and int(r["campaign_id"]) in costly_ids
        and "2025-01-01" <= r["signup_date"] <= "2025-12-31"
    )
    assert spend_2025 == TARGET_2025_SPEND
    assert h2_2025 == TARGET_H2_2025_SPEND
    assert customers_2025 == TARGET_2025_CUSTOMERS
    assert costly_spend_2025 == 551_738 and costly_customers_2025 == 432

    summary = {
        "aviso": SYNTHETIC_NOTE,
        "campanhas": len(CAMPAIGNS),
        "linhas": {name: len(rows) for name, rows in tables.items()},
        "gasto_total_2024_2025": sum(by_campaign_spend.values()),
        "gasto_2025": spend_2025,
        "gasto_jul_dez_2025": h2_2025,
        "clientes_adquiridos_por_campanhas_2025": customers_2025,
        "campanhas_custosas_2025_gasto": costly_spend_2025,
        "campanhas_custosas_2025_clientes": costly_customers_2025,
        "gabarito_cac": {c.campaign_name: c.cac for c in CAMPAIGNS},
        "gabarito_ros": {c.campaign_name: c.return_on_spend for c in CAMPAIGNS},
        "gabarito_churn": {c.campaign_name: c.churn_pct for c in CAMPAIGNS},
    }
    return tables, columns, summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera CSVs sinteticos para workspace.subscription_demo.")
    parser.add_argument("--output-dir", default="data/synthetic_subscription_demo")
    args = parser.parse_args()
    out_dir = Path(args.output_dir)
    tables, columns, summary = build_dataset()
    for name, rows in tables.items():
        write_csv(out_dir / f"{name}.csv", columns[name], rows)
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
