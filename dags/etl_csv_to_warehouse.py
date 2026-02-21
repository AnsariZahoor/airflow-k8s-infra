"""
ETL pipeline: Generate a synthetic CSV dataset, validate & clean it,
apply business transformations, and load to a target.

Demonstrates file-based ETL with quality checks using Airflow's
TaskFlow API and branching.
"""

from __future__ import annotations

import csv
import io
import logging
import random
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator

logger = logging.getLogger(__name__)

PRODUCT_CATALOG = {
    "WIDGET-A": {"category": "Widgets", "unit_cost": 12.50},
    "WIDGET-B": {"category": "Widgets", "unit_cost": 18.75},
    "GADGET-X": {"category": "Gadgets", "unit_cost": 45.00},
    "GADGET-Y": {"category": "Gadgets", "unit_cost": 67.30},
    "GIZMO-1": {"category": "Gizmos", "unit_cost": 8.99},
    "GIZMO-2": {"category": "Gizmos", "unit_cost": 15.49},
}

REGIONS = ["us-east", "us-west", "eu-west", "ap-south", "ap-east"]


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl", "demo", "warehouse"],
    default_args={
        "owner": "data-eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=3),
    },
    doc_md="""
    ## CSV-to-Warehouse ETL
    Generates synthetic sales orders, validates data quality,
    enriches with product catalog, and loads a summary.
    """,
)
def etl_csv_to_warehouse():

    @task()
    def generate_csv(num_rows: int = 500) -> str:
        """Simulate extracting a CSV from an SFTP / S3 source."""
        random.seed(42)
        buf = io.StringIO()
        writer = csv.DictWriter(
            buf,
            fieldnames=[
                "order_id",
                "product_sku",
                "quantity",
                "unit_price",
                "region",
                "order_date",
            ],
        )
        writer.writeheader()

        skus = list(PRODUCT_CATALOG.keys())
        for i in range(1, num_rows + 1):
            sku = random.choice(skus)
            qty = random.randint(1, 100)
            price = PRODUCT_CATALOG[sku]["unit_cost"] * random.uniform(0.9, 1.3)
            # Inject ~5% bad rows for quality-check demo
            if random.random() < 0.05:
                qty = -qty
            writer.writerow(
                {
                    "order_id": f"ORD-{i:06d}",
                    "product_sku": sku,
                    "quantity": qty,
                    "unit_price": round(price, 2),
                    "region": random.choice(REGIONS),
                    "order_date": (
                        datetime(2026, 1, 1) + timedelta(days=random.randint(0, 90))
                    ).strftime("%Y-%m-%d"),
                }
            )

        csv_text = buf.getvalue()
        logger.info("Generated CSV with %d rows", num_rows)
        return csv_text

    @task()
    def validate(csv_text: str) -> dict:
        reader = csv.DictReader(io.StringIO(csv_text))
        clean_rows: list[dict] = []
        rejected_rows: list[dict] = []

        for row in reader:
            qty = int(row["quantity"])
            price = float(row["unit_price"])
            if qty <= 0 or price <= 0:
                rejected_rows.append(row)
            else:
                row["quantity"] = qty
                row["unit_price"] = price
                clean_rows.append(row)

        logger.info(
            "Validation: %d clean, %d rejected", len(clean_rows), len(rejected_rows)
        )
        return {
            "clean": clean_rows,
            "rejected_count": len(rejected_rows),
            "total_count": len(clean_rows) + len(rejected_rows),
        }

    @task()
    def enrich(validated: dict) -> list[dict]:
        enriched = []
        for row in validated["clean"]:
            sku = row["product_sku"]
            meta = PRODUCT_CATALOG.get(sku, {})
            row["category"] = meta.get("category", "Unknown")
            row["line_total"] = round(row["quantity"] * row["unit_price"], 2)
            row["margin"] = round(
                row["unit_price"] - meta.get("unit_cost", 0), 2
            )
            enriched.append(row)
        logger.info("Enriched %d rows with catalog data", len(enriched))
        return enriched

    @task()
    def aggregate(enriched: list[dict]) -> dict:
        by_category: dict[str, dict] = {}
        by_region: dict[str, dict] = {}

        for row in enriched:
            cat = row["category"]
            reg = row["region"]
            lt = row["line_total"]

            for grouping, key in [(by_category, cat), (by_region, reg)]:
                if key not in grouping:
                    grouping[key] = {"revenue": 0.0, "orders": 0, "units": 0}
                grouping[key]["revenue"] += lt
                grouping[key]["orders"] += 1
                grouping[key]["units"] += row["quantity"]

        for g in (by_category, by_region):
            for v in g.values():
                v["revenue"] = round(v["revenue"], 2)

        return {"by_category": by_category, "by_region": by_region}

    @task()
    def load(aggregated: dict, validated: dict) -> None:
        logger.info("=== Sales Summary ===")

        logger.info("-- By Category --")
        for cat, stats in sorted(
            aggregated["by_category"].items(),
            key=lambda x: x[1]["revenue"],
            reverse=True,
        ):
            logger.info(
                "  %s: $%.2f revenue, %d orders, %d units",
                cat,
                stats["revenue"],
                stats["orders"],
                stats["units"],
            )

        logger.info("-- By Region --")
        for reg, stats in sorted(
            aggregated["by_region"].items(),
            key=lambda x: x[1]["revenue"],
            reverse=True,
        ):
            logger.info(
                "  %s: $%.2f revenue, %d orders",
                reg,
                stats["revenue"],
                stats["orders"],
            )

        logger.info(
            "Quality: %d/%d rows passed validation (%.1f%%)",
            validated["total_count"] - validated["rejected_count"],
            validated["total_count"],
            (validated["total_count"] - validated["rejected_count"])
            / validated["total_count"]
            * 100,
        )
        logger.info("Loaded (demo — replace with Redshift/BigQuery/Snowflake sink)")

    csv_data = generate_csv()
    validated = validate(csv_data)
    enriched = enrich(validated)
    aggregated = aggregate(enriched)
    load(aggregated, validated)


etl_csv_to_warehouse()
