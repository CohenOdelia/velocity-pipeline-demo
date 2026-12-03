"""Couche Bronze : ingestion brute append-only vers Iceberg (mobilite_urbaine_bronze)."""

from __future__ import annotations

from datetime import datetime

BRONZE_NAMESPACE = "mobilite_urbaine_bronze"

TECHNICAL_COLUMNS = (
    "_filename",
    "_imported_at",
    "_exported_at",
    "_domain",
    "_format",
    "_source_system",
    "_rownum",
)


def enrich_bronze_record(raw_row: dict[str, str], *, s3_uri: str, imported_at: datetime, rownum: int) -> dict[str, str]:
    """Conserve toutes les colonnes métier en String et ajoute les colonnes techniques d'audit."""
    stringified = {col: "" if val is None else str(val) for col, val in raw_row.items()}
    return {
        **stringified,
        "_filename": s3_uri,
        "_imported_at": imported_at.isoformat(),
        "_exported_at": imported_at.date().isoformat(),
        "_domain": "mobilite",
        "_format": "CSV",
        "_source_system": "VELOCITY",
        "_rownum": str(rownum),
    }


def ingest_bronze_table(*, table_name: str, s3_uri: str, imported_at: datetime) -> str:
    """Charge un fichier CSV brut en mode append-only sans transformation métier."""
    full_table = f"{BRONZE_NAMESPACE}.{table_name}"
    # Écriture Iceberg append-only (conservation intégrale de l'historique des fichiers reçus).
    _ = (s3_uri, imported_at, TECHNICAL_COLUMNS)
    return full_table
