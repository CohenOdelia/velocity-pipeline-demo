-- Couche Gold : snapshot actif (_is_current = 1) répliqué depuis Silver Iceberg vers Oracle
-- et exposé aux outils BI sous forme de vues métier.

CREATE OR REPLACE VIEW mobilite_urbaine_gold.v_vel_stations_ref AS
SELECT
    id_station,
    libelle_station,
    capacite_bornes,
    est_active,
    _imported_at
FROM mobilite_urbaine_silver.vel_stations_ref
WHERE _is_current = 1;

CREATE OR REPLACE VIEW mobilite_urbaine_gold.v_vel_velos_flotte AS
SELECT
    id_velo,
    mode_assistance,
    pourcentage_batterie,
    date_mise_en_service,
    _imported_at
FROM mobilite_urbaine_silver.vel_velos_flotte
WHERE _is_current = 1;

CREATE OR REPLACE VIEW mobilite_urbaine_gold.v_vel_trajets_usage AS
SELECT
    id_trajet,
    id_velo,
    date_heure_depart,
    duree_secondes,
    distance_metres,
    _imported_at
FROM mobilite_urbaine_silver.vel_trajets_usage
WHERE _is_current = 1;
