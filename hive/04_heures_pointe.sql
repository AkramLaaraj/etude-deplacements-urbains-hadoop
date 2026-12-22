-- =====================================================================
-- 04 - Demande par heure : identification de l'heure de pointe
-- Requete executee pour l'article (resultat : pic a 18 h, 642 115 trajets).
-- =====================================================================
SELECT h, SUM(trips) AS nb_trajets
FROM hourly
GROUP BY h
ORDER BY nb_trajets DESC;

-- Variante : la meme demande, separement semaine et week-end
-- (pmod(datediff(d,'1970-01-05'),7) : 0 = lundi, 5-6 = week-end)
SELECT CASE WHEN pmod(datediff(d,'1970-01-05'),7) >= 5 THEN 'weekend' ELSE 'weekday' END AS kind,
       h,
       SUM(trips) AS total
FROM hourly
GROUP BY CASE WHEN pmod(datediff(d,'1970-01-05'),7) >= 5 THEN 'weekend' ELSE 'weekday' END, h
ORDER BY kind, h;
