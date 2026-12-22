-- =====================================================================
-- 05 - Total de trajets par mois (controle de coherence)
-- La somme des trois mois doit egaler le total du controle MapReduce :
-- 10 149 050 trajets pour juillet + aout + septembre 2026.
-- C'est la preuve que Hive et MapReduce lisent les memes donnees.
-- =====================================================================
SELECT month(d) AS m, SUM(trips) AS total
FROM hourly
GROUP BY month(d)
ORDER BY m;
