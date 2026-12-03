# VeloCity Data Pipeline (POC fictif)

Pipeline d'ingestion **Médaillon** (`S3 Raw → Bronze Iceberg → Silver Iceberg SCD2 → Gold Iceberg & Oracle`) pour la plateforme fictive de mobilité douce **VeloCity**.

## Architecture

- **Orchestration** : Apache Airflow (`dags/dag_velocity_daily.py`, DAG `DAG_VELOCITY_DAILY`)
- **Couche Bronze** : ingestion brute append-only en Apache Iceberg (`pipelines/bronze_ingestion.py`)
- **Couche Silver** : déduplication, typage tolérant (`TRY_CAST` → `NULL` sans table de rejet) et historisation **SCD Type 2** (`pipelines/silver_scd2.py`)
- **Couche Gold** : snapshot actif (`_is_current = 1`) répliqué vers Oracle et exposé par vues métier (`sql/gold_views_oracle.sql`)

## Variables d'environnement

| Variable | Description | Exemple |
| --- | --- | --- |
| `RAW_BUCKET_PATH` | Chemin S3 d'atterrissage des fichiers CSV | `s3://velocity-raw-eu/daily/` |
| `ICEBERG_CATALOG` | Catalogue Lakehouse cible | `mobilite_catalog` |
| `ORACLE_GOLD_DSN` | Chaîne de connexion Oracle Gold | `oracle://gold_reader@db-gold:1521/BI` |
