-- =====================================================================
-- 02 - Top 10 des zones de prise en charge (juillet + aout + septembre)
-- On agrege d'abord (petit resultat), puis on joint les noms : la jointure
-- ne porte que sur 10 lignes au lieu de tout le jeu de donnees.
-- LEFT JOIN : une zone reste affichee meme si son nom est absent du referentiel.
-- =====================================================================
WITH top10 AS (
  SELECT CAST(split(k, '_')[2] AS INT) AS zone_id,
         SUM(trips) AS total_trips
  FROM hourly_raw
  WHERE substr(k, 1, 7) IN ('2026-07', '2026-08', '2026-09')
  GROUP BY CAST(split(k, '_')[2] AS INT)
  ORDER BY total_trips DESC, zone_id ASC
  LIMIT 10
)
SELECT t.zone_id, z.zone, z.borough, t.total_trips
FROM top10 t
LEFT JOIN zones z ON t.zone_id = z.locationid
ORDER BY t.total_trips DESC, t.zone_id ASC;

-- Resultat attendu (debut) :
--   237  Upper East Side South  423117
--   132  JFK Airport            422035
--   161  Midtown Center         416429
