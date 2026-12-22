-- =====================================================================
-- 01 - Tables externes et vues
-- Les tables sont EXTERNAL : Hive lit les fichiers deja ecrits par Hadoop,
-- il ne copie rien. Supprimer la table ne supprime pas les donnees.
-- =====================================================================

-- Reference des zones (265 lignes, 4 colonnes, sans en-tete)
CREATE EXTERNAL TABLE zones (
  locationid INT,
  borough STRING,
  zone STRING,
  service_zone STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/maria_dev/zones';

-- Sortie du Job 1 : cle = date_heure_zone, valeur = nombre de trajets
CREATE EXTERNAL TABLE hourly_raw (
  k STRING,
  trips BIGINT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/maria_dev/out_hourly_3m';

-- Sortie du Job 2 : cle = zone_depart_zone_arrivee
CREATE EXTERNAL TABLE flows_raw (
  k STRING,
  trips BIGINT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/user/maria_dev/out_flows_3m';

-- Vues : on decoupe la cle une seule fois, les requetes deviennent lisibles
-- DROP VIEW d'abord : sur une VM ou la vue existe deja, CREATE VIEW est refuse.
DROP VIEW IF EXISTS hourly;
CREATE VIEW hourly AS
SELECT to_date(split(k,'_')[0]) d,
       CAST(split(k,'_')[1] AS INT) h,
       CAST(split(k,'_')[2] AS INT) zone_id,
       trips
FROM hourly_raw;

DROP VIEW IF EXISTS flows;
CREATE VIEW flows AS
SELECT CAST(split(k,'_')[0] AS INT) pu,
       CAST(split(k,'_')[1] AS INT) do_,
       trips
FROM flows_raw;

-- Verification apres creation
DESCRIBE zones;
SELECT COUNT(*) FROM zones;      -- attendu : 265
SELECT * FROM hourly LIMIT 5;    -- doit afficher date, heure, zone, trajets
