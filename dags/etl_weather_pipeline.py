"""
ETL pipeline: Fetch weather data for multiple cities, normalize it,
compute aggregates, and produce a summary report.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

CITIES = [
    {"name": "London", "lat": 51.51, "lon": -0.13},
    {"name": "New York", "lat": 40.71, "lon": -74.01},
    {"name": "Tokyo", "lat": 35.68, "lon": 139.69},
    {"name": "Sydney", "lat": -33.87, "lon": 151.21},
    {"name": "Dubai", "lat": 25.20, "lon": 55.27},
]


@dag(
    schedule="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["etl", "demo", "weather"],
    default_args={
        "owner": "data-eng",
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
    },
    doc_md="""
    ## Weather ETL Pipeline
    Fetches current weather from Open-Meteo (no API key needed),
    normalizes temperatures, and computes a global summary.
    """,
)
def etl_weather_pipeline():

    @task()
    def extract_weather(city: dict) -> dict:
        import requests

        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={city['lat']}&longitude={city['lon']}"
            f"&current_weather=true"
        )
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        weather = data["current_weather"]
        logger.info(
            "%s: %.1f°C, wind %.1f km/h",
            city["name"],
            weather["temperature"],
            weather["windspeed"],
        )
        return {
            "city": city["name"],
            "lat": city["lat"],
            "lon": city["lon"],
            "temperature_c": weather["temperature"],
            "windspeed_kmh": weather["windspeed"],
            "weather_code": weather["weathercode"],
            "observation_time": weather["time"],
        }

    @task()
    def transform_and_enrich(records: list[dict]) -> list[dict]:
        wmo_codes = {
            0: "Clear sky",
            1: "Mainly clear",
            2: "Partly cloudy",
            3: "Overcast",
            45: "Fog",
            48: "Depositing rime fog",
            51: "Light drizzle",
            53: "Moderate drizzle",
            55: "Dense drizzle",
            61: "Slight rain",
            63: "Moderate rain",
            65: "Heavy rain",
            71: "Slight snow",
            73: "Moderate snow",
            75: "Heavy snow",
            95: "Thunderstorm",
        }

        for r in records:
            r["temperature_f"] = round(r["temperature_c"] * 9 / 5 + 32, 1)
            r["windspeed_mph"] = round(r["windspeed_kmh"] * 0.621371, 1)
            r["condition"] = wmo_codes.get(r["weather_code"], "Unknown")

        return records

    @task()
    def compute_summary(records: list[dict]) -> dict:
        temps = [r["temperature_c"] for r in records]
        winds = [r["windspeed_kmh"] for r in records]

        hottest = max(records, key=lambda r: r["temperature_c"])
        coldest = min(records, key=lambda r: r["temperature_c"])
        windiest = max(records, key=lambda r: r["windspeed_kmh"])

        summary = {
            "city_count": len(records),
            "avg_temp_c": round(sum(temps) / len(temps), 1),
            "max_temp_c": max(temps),
            "min_temp_c": min(temps),
            "avg_wind_kmh": round(sum(winds) / len(winds), 1),
            "hottest_city": hottest["city"],
            "coldest_city": coldest["city"],
            "windiest_city": windiest["city"],
        }
        logger.info("Summary: %s", summary)
        return summary

    @task()
    def load_report(records: list[dict], summary: dict) -> None:
        logger.info("=== Global Weather Report ===")
        for r in records:
            logger.info(
                "  %s: %.1f°C (%.1f°F) | %s | wind %.1f km/h",
                r["city"],
                r["temperature_c"],
                r["temperature_f"],
                r["condition"],
                r["windspeed_kmh"],
            )
        logger.info("--- Summary ---")
        logger.info(
            "  Hottest: %s | Coldest: %s | Windiest: %s",
            summary["hottest_city"],
            summary["coldest_city"],
            summary["windiest_city"],
        )
        logger.info(
            "  Avg temp: %.1f°C | Avg wind: %.1f km/h",
            summary["avg_temp_c"],
            summary["avg_wind_kmh"],
        )
        logger.info("Loaded report (demo — replace with S3/Slack/DB sink)")

    raw = extract_weather.expand(city=CITIES)
    enriched = transform_and_enrich(raw)
    summary = compute_summary(enriched)
    load_report(enriched, summary)


etl_weather_pipeline()
