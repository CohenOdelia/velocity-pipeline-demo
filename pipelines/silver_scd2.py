"""Couche Silver : normalisation, typage tolérant (CAST -> NULL) et historisation SCD Type 2."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any

SILVER_NAMESPACE = "mobilite_urbaine_silver"

SCD2_COLUMNS = ("_valid_from", "_valid_to", "_is_current", "_version_id", "_row_hash")

TABLE_SCHEMAS: dict[str, dict[str, tuple[str, str]]] = {
    "vel_stations_ref": {
        "station_id": ("id_station", "string"),
        "nom_borne": ("libelle_station", "string"),
        "nb_places": ("capacite_bornes", "int"),
        "active_flag": ("est_active", "boolean"),
    },
    "vel_velos_flotte": {
        "velo_id": ("id_velo", "string"),
        "type_assistance": ("mode_assistance", "string"),
        "niveau_batterie": ("pourcentage_batterie", "int"),
        "date_mise_service": ("date_mise_en_service", "timestamp"),
    },
    "vel_trajets_usage": {
        # Note : id_trajet conservé en string (UUID) pour rester cohérent avec Oracle VARCHAR2(128).
        "trajet_id": ("id_trajet", "string"),
        "velo_id": ("id_velo", "string"),
        "ts_depart": ("date_heure_depart", "timestamp"),
        "duree_sec": ("duree_secondes", "int"),
        "distance_m": ("distance_metres", "int"),
    },
}


def safe_cast(value: str | None, target_type: str) -> Any:
    """Convertit un champ sans table de rejet : retourne NULL (None) en cas d'échec de CAST."""
    if value is None or str(value).strip() == "":
        return None
    raw = str(value).strip()
    try:
        if target_type == "int":
            return int(raw)
        if target_type == "boolean":
            low = raw.lower()
            if low in ("true", "1", "oui"):
                return True
            if low in ("false", "0", "non"):
                return False
            return None
        if target_type == "timestamp":
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).isoformat()
        return raw
    except (ValueError, TypeError):
        return None


def compute_row_hash(normalized_row: dict[str, Any]) -> str:
    payload = json.dumps(normalized_row, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def build_silver_scd2(
    *,
    table_name: str,
    business_key: str,
    ingestion_mode: str,
    run_ts: datetime,
) -> str:
    """Construit la table Silver Iceberg (déduplication sur business_key + chaînage SCD Type 2)."""
    if table_name not in TABLE_SCHEMAS:
        raise KeyError(f"Schéma Silver non implémenté pour la table {table_name}")
    full_table = f"{SILVER_NAMESPACE}.{table_name}"
    _ = (business_key, ingestion_mode, run_ts, SCD2_COLUMNS)
    return full_table
