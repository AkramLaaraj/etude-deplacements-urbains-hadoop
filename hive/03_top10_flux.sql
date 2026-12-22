-- =====================================================================
-- 03 - Top 10 des flux origine -> destination
-- On trie et on limite dans la sous-requete, puis on joint 10 lignes au
-- referentiel : la jointure ne porte pas sur tout le jeu de donnees.
-- On affiche aussi pu et do_ : certaines zones portent le meme nom sur des
-- identifiants differents (Jamaica Bay, Allerton/Pelham Gardens...).
-- Mesure : 210 s.
-- =====================================================================
SELECT t.pu, t.do_, zp.zone AS origine, zd.zone AS destination, t.trips
FROM (SELECT pu, do_, trips FROM flows ORDER BY trips DESC LIMIT 10) t
JOIN zones zp ON t.pu  = zp.locationid
JOIN zones zd ON t.do_ = zd.locationid
ORDER BY t.trips DESC;
