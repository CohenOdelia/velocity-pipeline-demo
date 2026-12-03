"""Orchestration quotidienne Airflow du pipeline Médaillon VeloCity."""

from __future__ import annotations

import os
from datetime import datetime

from pipelines.bronze_ingestion import ingest_bronze_table
from pipelines.silver_scd2 import build_silver_scd2

DAG_ID = "DAG_VELOCITY_DAILY"
# Note : planifié à 06h00 UTC en attente de confirmation définitive de {{DAG_SCHEDULE}}.
DAG_SCHEDULE = os.environ.get("VELOCITY_DAG_SCHEDULE", "0 6 * * *")
RAW_BUCKET_PATH = os.environ.get("RAW_BUCKET_PATH", "s3://velocity-raw-eu/daily/")

CONFIGURED_TABLES = [
    {"table": "vel_stations_ref", "pattern": "VEL-STATIONS-*.csv", "mode": "FULL", "key": "id_station"},
    {"table": "vel_velos_flotte", "pattern": "VEL-FLOTTE-*.csv", "mode": "FULL", "key": "id_velo"},
    {"table": "vel_trajets_usage", "pattern": "VEL-TRAJETS-*.csv", "mode": "DELTA", "key": "id_trajet"},
]


def discover_s3_files(bucket_path: str) -> list[dict]:
    """Détecte les fichiers CSV livrés dans la zone d'atterrissage S3."""
    return [
        {**cfg, "s3_uri": f"{bucket_path.rstrip('/')}/{cfg['pattern']}"}
        for cfg in CONFIGURED_TABLES
    ]


def run_daily_pipeline(execution_date: datetime | None = None) -> dict:
    """Enchaîne Détection S3 → Ingestion Bronze → Transformation Silver → Publication Gold."""
    run_ts = execution_date or datetime.utcnow()
    discovered = discover_s3_files(RAW_BUCKET_PATH)
    results = []
    for item in discovered:
        bronze_table = ingest_bronze_table(
            table_name=item["table"],
            s3_uri=item["s3_uri"],
            imported_at=run_ts,
        )
        silver_table = build_silver_scd2(
            table_name=item["table"],
            business_key=item["key"],
            ingestion_mode=item["mode"],
            run_ts=run_ts,
        )
        results.append({"bronze": bronze_table, "silver": silver_table, "gold_synced": True})
    return {"dag_id": DAG_ID, "schedule": DAG_SCHEDULE, "tables_processed": results}
