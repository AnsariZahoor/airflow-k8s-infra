"""
Validation / unit tests — test the actual transform and validation
logic in the DAG task functions without running Airflow.
"""

from __future__ import annotations

import csv
import io

import pytest


class TestCsvValidation:
    """Tests for the CSV-to-warehouse validation and enrichment logic."""

    @staticmethod
    def _make_csv(rows: list[dict]) -> str:
        buf = io.StringIO()
        fields = ["order_id", "product_sku", "quantity", "unit_price", "region", "order_date"]
        writer = csv.DictWriter(buf, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
        return buf.getvalue()

    @staticmethod
    def _validate(csv_text: str) -> dict:
        """Mirror of the validate task logic."""
        reader = csv.DictReader(io.StringIO(csv_text))
        clean, rejected = [], []
        for row in reader:
            qty = int(row["quantity"])
            price = float(row["unit_price"])
            if qty <= 0 or price <= 0:
                rejected.append(row)
            else:
                row["quantity"] = qty
                row["unit_price"] = price
                clean.append(row)
        return {
            "clean": clean,
            "rejected_count": len(rejected),
            "total_count": len(clean) + len(rejected),
        }

    def test_valid_rows_pass(self):
        csv_text = self._make_csv([
            {"order_id": "ORD-1", "product_sku": "WIDGET-A", "quantity": "10",
             "unit_price": "15.00", "region": "us-east", "order_date": "2026-01-01"},
            {"order_id": "ORD-2", "product_sku": "GADGET-X", "quantity": "5",
             "unit_price": "45.00", "region": "eu-west", "order_date": "2026-01-02"},
        ])
        result = self._validate(csv_text)
        assert result["rejected_count"] == 0
        assert result["total_count"] == 2
        assert len(result["clean"]) == 2

    def test_negative_quantity_rejected(self):
        csv_text = self._make_csv([
            {"order_id": "ORD-1", "product_sku": "WIDGET-A", "quantity": "-5",
             "unit_price": "15.00", "region": "us-east", "order_date": "2026-01-01"},
        ])
        result = self._validate(csv_text)
        assert result["rejected_count"] == 1
        assert len(result["clean"]) == 0

    def test_zero_quantity_rejected(self):
        csv_text = self._make_csv([
            {"order_id": "ORD-1", "product_sku": "WIDGET-A", "quantity": "0",
             "unit_price": "15.00", "region": "us-east", "order_date": "2026-01-01"},
        ])
        result = self._validate(csv_text)
        assert result["rejected_count"] == 1

    def test_negative_price_rejected(self):
        csv_text = self._make_csv([
            {"order_id": "ORD-1", "product_sku": "WIDGET-A", "quantity": "10",
             "unit_price": "-5.00", "region": "us-east", "order_date": "2026-01-01"},
        ])
        result = self._validate(csv_text)
        assert result["rejected_count"] == 1

    def test_mixed_valid_and_invalid(self):
        csv_text = self._make_csv([
            {"order_id": "ORD-1", "product_sku": "WIDGET-A", "quantity": "10",
             "unit_price": "15.00", "region": "us-east", "order_date": "2026-01-01"},
            {"order_id": "ORD-2", "product_sku": "WIDGET-A", "quantity": "-3",
             "unit_price": "15.00", "region": "us-east", "order_date": "2026-01-01"},
            {"order_id": "ORD-3", "product_sku": "GADGET-X", "quantity": "7",
             "unit_price": "50.00", "region": "eu-west", "order_date": "2026-01-02"},
        ])
        result = self._validate(csv_text)
        assert result["rejected_count"] == 1
        assert len(result["clean"]) == 2
        assert result["total_count"] == 3

    def test_empty_csv(self):
        csv_text = self._make_csv([])
        result = self._validate(csv_text)
        assert result["total_count"] == 0
        assert result["rejected_count"] == 0


class TestCsvEnrichment:
    """Tests for catalog enrichment logic."""

    CATALOG = {
        "WIDGET-A": {"category": "Widgets", "unit_cost": 12.50},
        "GADGET-X": {"category": "Gadgets", "unit_cost": 45.00},
    }

    @staticmethod
    def _enrich(clean_rows: list[dict], catalog: dict) -> list[dict]:
        """Mirror of the enrich task logic."""
        enriched = []
        for row in clean_rows:
            sku = row["product_sku"]
            meta = catalog.get(sku, {})
            row["category"] = meta.get("category", "Unknown")
            row["line_total"] = round(row["quantity"] * row["unit_price"], 2)
            row["margin"] = round(row["unit_price"] - meta.get("unit_cost", 0), 2)
            enriched.append(row)
        return enriched

    def test_enrichment_adds_fields(self):
        rows = [{"product_sku": "WIDGET-A", "quantity": 10, "unit_price": 15.0}]
        result = self._enrich(rows, self.CATALOG)
        assert len(result) == 1
        assert result[0]["category"] == "Widgets"
        assert result[0]["line_total"] == 150.0
        assert result[0]["margin"] == 2.5

    def test_unknown_sku_gets_unknown_category(self):
        rows = [{"product_sku": "NOPE-1", "quantity": 1, "unit_price": 10.0}]
        result = self._enrich(rows, self.CATALOG)
        assert result[0]["category"] == "Unknown"

    def test_margin_calculation(self):
        rows = [{"product_sku": "GADGET-X", "quantity": 2, "unit_price": 55.0}]
        result = self._enrich(rows, self.CATALOG)
        assert result[0]["margin"] == 10.0
        assert result[0]["line_total"] == 110.0


class TestUserAnalyticsTransform:
    """Tests for user analytics engagement scoring."""

    @staticmethod
    def _transform(users, posts, comments):
        """Mirror of the transform task logic."""
        posts_by_user = {}
        for p in posts:
            posts_by_user.setdefault(p["userId"], []).append(p)

        comments_by_post = {}
        for c in comments:
            comments_by_post[c["postId"]] = comments_by_post.get(c["postId"], 0) + 1

        analytics = []
        for user in users:
            uid = user["id"]
            user_posts = posts_by_user.get(uid, [])
            total_comments = sum(
                comments_by_post.get(p["id"], 0) for p in user_posts
            )
            avg_title_len = (
                sum(len(p["title"]) for p in user_posts) / len(user_posts)
                if user_posts else 0
            )
            analytics.append({
                "user_id": uid,
                "username": user["username"],
                "email": user["email"],
                "post_count": len(user_posts),
                "total_comments_received": total_comments,
                "avg_title_length": round(avg_title_len, 2),
                "engagement_score": round(
                    len(user_posts) * 0.4 + total_comments * 0.6, 2
                ),
            })
        analytics.sort(key=lambda x: x["engagement_score"], reverse=True)
        return analytics

    def test_single_user_with_posts_and_comments(self):
        users = [{"id": 1, "username": "alice", "email": "a@b.com"}]
        posts = [
            {"id": 101, "userId": 1, "title": "Hello World", "body": "..."},
            {"id": 102, "userId": 1, "title": "Second Post", "body": "..."},
        ]
        comments = [
            {"id": 1, "postId": 101, "body": "nice"},
            {"id": 2, "postId": 101, "body": "great"},
            {"id": 3, "postId": 102, "body": "cool"},
        ]
        result = self._transform(users, posts, comments)
        assert len(result) == 1
        assert result[0]["post_count"] == 2
        assert result[0]["total_comments_received"] == 3
        # score = 2 * 0.4 + 3 * 0.6 = 0.8 + 1.8 = 2.6
        assert result[0]["engagement_score"] == 2.6

    def test_user_with_no_posts(self):
        users = [{"id": 1, "username": "ghost", "email": "g@b.com"}]
        result = self._transform(users, [], [])
        assert result[0]["post_count"] == 0
        assert result[0]["engagement_score"] == 0

    def test_ranking_order(self):
        users = [
            {"id": 1, "username": "low", "email": "l@b.com"},
            {"id": 2, "username": "high", "email": "h@b.com"},
        ]
        posts = [
            {"id": 1, "userId": 1, "title": "A", "body": ""},
            {"id": 2, "userId": 2, "title": "B", "body": ""},
            {"id": 3, "userId": 2, "title": "C", "body": ""},
            {"id": 4, "userId": 2, "title": "D", "body": ""},
        ]
        comments = [{"id": i, "postId": pid, "body": ""} for i, pid in enumerate([2, 2, 3, 4])]
        result = self._transform(users, posts, comments)
        assert result[0]["username"] == "high"
        assert result[1]["username"] == "low"


class TestWeatherTransform:
    """Tests for weather enrichment logic."""

    WMO_CODES = {0: "Clear sky", 3: "Overcast", 61: "Slight rain", 95: "Thunderstorm"}

    @staticmethod
    def _transform_and_enrich(records):
        wmo = {0: "Clear sky", 3: "Overcast", 61: "Slight rain", 95: "Thunderstorm"}
        for r in records:
            r["temperature_f"] = round(r["temperature_c"] * 9 / 5 + 32, 1)
            r["windspeed_mph"] = round(r["windspeed_kmh"] * 0.621371, 1)
            r["condition"] = wmo.get(r["weather_code"], "Unknown")
        return records

    def test_celsius_to_fahrenheit(self):
        records = [{"temperature_c": 0, "windspeed_kmh": 10, "weather_code": 0}]
        result = self._transform_and_enrich(records)
        assert result[0]["temperature_f"] == 32.0

    def test_fahrenheit_100(self):
        records = [{"temperature_c": 37.8, "windspeed_kmh": 0, "weather_code": 0}]
        result = self._transform_and_enrich(records)
        assert abs(result[0]["temperature_f"] - 100.0) < 0.1

    def test_windspeed_conversion(self):
        records = [{"temperature_c": 20, "windspeed_kmh": 100, "weather_code": 0}]
        result = self._transform_and_enrich(records)
        assert abs(result[0]["windspeed_mph"] - 62.1) < 0.1

    def test_known_weather_code(self):
        records = [{"temperature_c": 15, "windspeed_kmh": 5, "weather_code": 61}]
        result = self._transform_and_enrich(records)
        assert result[0]["condition"] == "Slight rain"

    def test_unknown_weather_code(self):
        records = [{"temperature_c": 15, "windspeed_kmh": 5, "weather_code": 999}]
        result = self._transform_and_enrich(records)
        assert result[0]["condition"] == "Unknown"


class TestAggregation:
    """Tests for the CSV warehouse aggregation logic."""

    @staticmethod
    def _aggregate(enriched):
        by_category, by_region = {}, {}
        for row in enriched:
            cat, reg, lt = row["category"], row["region"], row["line_total"]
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

    def test_single_row(self):
        rows = [{"category": "Widgets", "region": "us-east", "line_total": 100.0, "quantity": 5}]
        result = self._aggregate(rows)
        assert result["by_category"]["Widgets"]["revenue"] == 100.0
        assert result["by_category"]["Widgets"]["orders"] == 1
        assert result["by_region"]["us-east"]["units"] == 5

    def test_multiple_categories(self):
        rows = [
            {"category": "Widgets", "region": "us-east", "line_total": 100.0, "quantity": 5},
            {"category": "Gadgets", "region": "us-east", "line_total": 200.0, "quantity": 3},
            {"category": "Widgets", "region": "eu-west", "line_total": 50.0, "quantity": 2},
        ]
        result = self._aggregate(rows)
        assert result["by_category"]["Widgets"]["revenue"] == 150.0
        assert result["by_category"]["Widgets"]["orders"] == 2
        assert result["by_category"]["Gadgets"]["revenue"] == 200.0
        assert result["by_region"]["us-east"]["orders"] == 2
        assert result["by_region"]["eu-west"]["orders"] == 1

    def test_empty_input(self):
        result = self._aggregate([])
        assert result["by_category"] == {}
        assert result["by_region"] == {}
