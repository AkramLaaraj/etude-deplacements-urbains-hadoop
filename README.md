# Projet Big Data - Sujet 4 : habitudes de deplacement urbain avec Hadoop

**Article : Analyse et prevision de la demande de transport urbain sur une plateforme
Hadoop : application aux trajets en taxi de la ville de New York**

Mohamed Bouich et Akram Laaraj - FST Al Hoceima
Module Big Data, encadre par Pr. Mourad Fariss


[Lire l'article (PDF)](article/article.pdf)

## Objectif

Caracteriser puis prevoir la demande de taxis a New York, par zone et par heure :
zones les plus frequentees, heures de pointe, flux origine -> destination, puis
comparaison de quatre modeles de prevision.

## Chaine de traitement

Parquet -> nettoyage (pandas) -> HDFS -> MapReduce -> Hive et Spark MLlib -> figures

![Architecture](article/figs/fig0_architecture.png)

**Technologies :** HDFS, YARN, MapReduce (Hadoop Streaming), Hive (Tez),
Spark MLlib, pandas, Matplotlib.

## Principaux resultats

- Meilleur modele (M3) : RMSE 18,24, MAE 5,28, R2 0,885.
- Pic de demande a 18 h, creux a 4 h.
- Flux principal : Upper East Side South -> Upper East Side North (56 672 trajets).

![Top des zones](article/figs/fig6_zones.png)
![Top des flux](article/figs/fig1_flux.png)
![Erreur par modele](article/figs/fig3_modeles.png)

## Code source

Code source commente, requetes Hive et interface de demonstration.
Donnees : Yellow Taxi Trip Records, juillet - septembre 2026 (10 149 050 trajets).

## 1. Contenu du dossier

```
code/
  nettoyage.py          Nettoyage des Parquet bruts -> un TSV par mois (pandas)
  cleaning_log_3mois.csv  Journal du nettoyage : effectif de chaque filtre, mois par mois
  mapper_hourly.py      Job 1 : trajets par (date, heure, zone de depart)
  mapper_flows.py       Job 2 : flux zone de depart -> zone d'arrivee
  reducer.py            Reducer commun aux deux jobs (et combiner)
  script_modeles_v4.py  Spark MLlib : grille calendaire, variables de decalage, M0 a M3
  predire.py            Recharge le modele M3 sauvegarde et reecrit predictions.csv sans reentrainer
  figures.py            Produit les figures 2 a 7 de l'article a partir des agregats
  figure_architecture.py  Produit la figure 1 (schema de la chaine de traitement)
  build_interface.py    Construit la page HTML de demonstration a partir des predictions
hive/
  01_tables_et_vues.sql     tables externes + vues (decoupage de la cle)
  02_top10_zones.sql        top 10 des zones de prise en charge
  03_top10_flux.sql         top 10 des flux origine -> destination
  04_heures_pointe.sql      heures de pointe, semaine / week-end
  05_trajets_par_mois.sql   controle de coherence : somme par mois
article/
  article.pdf           article au format IEEE
  article.tex           source LaTeX de l'article
  IEEEtran.cls          classe IEEE (fournie pour compiler hors ligne)
  figs/                 les 7 figures utilisees par l'article
```

## 2. Ordre d'execution

### 2.1 Nettoyage des donnees brutes (poste de travail)

```
python nettoyage.py
```

Le script lit les fichiers mensuels `yellow_tripdata_2026-XX.parquet` et ecrit un
TSV par mois (`trips_2026-XX.tsv` : 6 colonnes, sans en-tete). Quatre filtres sont
appliques dans un ordre fixe et leur effet est compte pour chaque mois :

| Mois | Trajets bruts | Dans le mois | Duree valide | Distance > 0 | Zones 1-263 (final) |
|---|---|---|---|---|---|
| 2026-07 | 3 530 109 | 3 530 063 | 3 487 710 | 3 360 645 | 3 335 575 |
| 2026-08 | 3 336 716 | 3 336 701 | 3 293 474 | 3 177 524 | 3 155 265 |
| 2026-09 | 3 876 044 | 3 876 022 | 3 827 802 | 3 681 594 | 3 658 210 |
| **Total** | | | | | **10 149 050** |

Le nettoyage retire 593 819 trajets sur 10 742 869 (5,5 %). Le detail est ecrit dans
`cleaning_log.csv` (copie fournie : `code/cleaning_log_3mois.csv`). Ce total de 10 149 050 trajets
est le meme que celui rendu par Hive (`SELECT COUNT(*)`) et par Spark : c'est le
premier controle de coherence du projet, il se verifie avant tout le reste.

### 2.2 Deposer les donnees dans HDFS

```
hdfs dfs -mkdir -p /user/maria_dev/trips /user/maria_dev/zones
hdfs dfs -put trips_2026-07.tsv trips_2026-08.tsv trips_2026-09.tsv /user/maria_dev/trips
hdfs dfs -put zones.tsv /user/maria_dev/zones
hdfs dfs -ls -h /user/maria_dev/trips
```

### 2.3 Job 1 - agregation horaire

```
time hadoop jar /usr/hdp/current/hadoop-mapreduce-client/hadoop-streaming.jar \
  -files mapper_hourly.py,reducer.py \
  -mapper "python mapper_hourly.py" \
  -combiner "python reducer.py" \
  -reducer "python reducer.py" \
  -input /user/maria_dev/trips \
  -output /user/maria_dev/out_hourly_3m
```

### 2.4 Job 2 - flux entre zones

```
time hadoop jar /usr/hdp/current/hadoop-mapreduce-client/hadoop-streaming.jar \
  -files mapper_flows.py,reducer.py \
  -mapper "python mapper_flows.py" \
  -combiner "python reducer.py" \
  -reducer "python reducer.py" \
  -input /user/maria_dev/trips \
  -output /user/maria_dev/out_flows_3m
```

### 2.5 Controle des volumes (a ne pas sauter)

```
hdfs dfs -cat /user/maria_dev/out_hourly_3m/part-* | awk -F'\t' '{s+=$2} END {print s}'
hdfs dfs -cat /user/maria_dev/out_flows_3m/part-*  | awk -F'\t' '{s+=$2} END {print s}'
```

Les deux doivent afficher **10 149 050**. Le nombre d'enregistrements de `out_hourly_3m`
est **288 663** (nombre de combinaisons date x heure x zone reellement observees).

### 2.6 Hive

```
beeline -u jdbc:hive2://localhost:10000 -n maria_dev
```

Puis executer les fichiers de `hive/` dans l'ordre. Si une erreur de permission
apparait (Ranger), voir la section 5.

### 2.7 Modeles Spark

```
spark-submit script_modeles_v4.py
```

Le script affiche les metriques des quatre modeles, l'importance des variables,
puis exporte les predictions dans `/user/maria_dev/export_predictions`.

Pour garder une trace de l'execution :

```
PYTHONUNBUFFERED=1 spark-submit script_modeles_v4.py 2>&1 | tee run_v4.log
```

Sorties attendues, a comparer avec la section 3 :

```
('lignes observees      :', 288663)
('total trajets         :', 10149050)
('M3', (18.2411, 5.2764, 0.8845))
('export :', 187200, 'lignes')
DONE
```

Il sauvegarde aussi les quatre modeles dans HDFS, sous `/user/maria_dev/models` :

```
m1/                     RandomForestRegressionModel (zone, heure, jour de semaine)
m2/                     idem + historique 1 jour
m3/                     modele final, celui de l'article (historique 1 et 7 jours, moyenne 7 jours)
m0_moyennes_zone_heure/ table des moyennes par (zone, heure) apprises sur le train
m0_moyenne_globale/     moyenne globale, pour remplir les cellules inconnues
```

Une fois ces dossiers en place, **plus besoin de reentrainer** pour reconstruire
l'interface : soit on garde `predictions.csv`, soit on le regenere en quelques
secondes depuis le modele sauvegarde.

```
spark-submit predire.py
```

`predire.py` recharge `m3`, refait les memes variables, verifie que la RMSE et la MAE
retombent sur 18,24 et 5,28, puis ecrit `predictions.csv`. Le reentrainement
(10 a 25 minutes) ne sert plus qu'a changer les hyperparametres.

### 2.8 Interface de demonstration

```
hdfs dfs -getmerge /user/maria_dev/export_predictions predictions.csv
hdfs dfs -getmerge /user/maria_dev/zones zones.tsv
python build_interface.py predictions.csv zones.tsv interface.html
```

La table `zones` est externe et pointe sur `/user/maria_dev/zones` : le fichier se
recupere directement depuis HDFS, sans passer par Hive. Attendu :

```
lignes lues      : 187200
lignes ignorees  : 0
zones            : 260
jours            : 30
noms de zones    : 265
ok : 187200 lignes, 6240 cellules, 30 jours -> interface.html
```

Ouvrir `interface.html` dans un navigateur : on choisit une zone et une heure, et on
compare la prevision au reel jour par jour sur septembre. `build_interface.py` accepte
indifferemment les deux formats de predictions (`date,zone,hour,reel,pred` et
`date,hour,zone,trips,prediction`) : les colonnes sont reconnues par leur nom.

### 2.9 Figures de l'article

Les figures 2 a 5 se recalculent a partir des sorties deja presentes dans HDFS :

```
hdfs dfs -getmerge /user/maria_dev/out_hourly_3m hourly.tsv
hdfs dfs -getmerge /user/maria_dev/out_flows_3m flows.tsv
beeline --outputformat=csv2 -e "SELECT locationid, zone FROM zones" > zones.csv
python figures.py
```

La requete `SELECT locationid, zone FROM zones` se lance dans la meme session Hive
que la creation des tables (le nom de la base n'est pas prefixe). Si elle repond
"Table not found", lancer `SHOW TABLES;` puis prefixer : `SELECT locationid, zone FROM
<base>.zones`.

`hourly.tsv` et `flows.tsv` sont des **TSV** (les jobs MapReduce ecrivent
`cle<TAB>valeur`) ; `getmerge` ne fait que recoller les `part-00000` de chaque dossier
dans un seul fichier local, il ne cree aucune donnee. `zones.csv` est un vrai CSV, ecrit
par `beeline --outputformat=csv2`.

Le script affiche le total de trajets lu dans l'agregat : il doit valoir **10 149 050**.
S'il differe, c'est que `hourly.tsv` contient autre chose que les trois mois (doublon
de `getmerge`, fichier deja present dans le dossier de sortie).

Il ecrit six images : `fig2_demande_par_mois.png`, `fig3_demande_par_heure.png`,
`fig4_top10_zones.png`, `fig5_top15_flux.png`, `fig6_erreur_modeles.png`,
`fig7_importance_variables.png`. Les figures 6 et 7 ne dependent pas de l'agregat :
leurs valeurs sont celles imprimees par `script_modeles_v4.py`, ecrites dans le script
pour que les figures soient reproductibles sans relancer Spark.

La figure 1 (schema de la chaine) est produite par `python figure_architecture.py` : HDFS y
apparait une seule fois, avec ses trois dossiers (`/trips`, `/out_hourly_3m`, `/out_flows_3m`).

### 2.10 Recompiler l'article

```
cd article
pdflatex article.tex
pdflatex article.tex      # deux passes : references et numeros de figures
```

## 3. Resultats de reference (une seule execution, a reproduire a l'identique)

| Modele | RMSE | MAE | R2 |
|---|---|---|---|
| M0 - moyenne historique | 21,16 | 6,52 | 0,845 |
| M1 - foret sans decalage | 49,10 | 24,31 | 0,163 |
| M2 - historique 1 jour | 20,19 | 6,35 | 0,859 |
| M3 - historique 7 jours | **18,24** | **5,28** | **0,885** |

Top 3 des zones : Upper East Side South 423 117, JFK Airport 422 035,
Midtown Center 416 429. Pic horaire : 18 h (642 115 trajets), creux : 4 h (90 193).

Hyperparametres des forets : 40 arbres, profondeur 8, graine 42.

La foret sans decalage (M1) fait moins bien que la moyenne historique (M0). Causes
possibles, non departagees par l'experience : encodage numerique de la zone,
profondeur limitee a 8, discretisation et sous-echantillonnage des variables.
M3 reduit la RMSE de 14 % par rapport a M0 ; une partie de cet avantage peut tenir
a la hausse de la demande en septembre, que M0 ne suit pas.

## 4. Deux points methodologiques

1. **La grille calendaire.** L'agregat MapReduce ne contient que les cellules observees.
   Un `lag` calcule directement dessus renvoie l'enregistrement precedent, pas la veille.
   La grille complete (92 jours x 24 h x 260 zones = 574 080 cellules) est donc
   reconstruite avant tout decalage, les cellules absentes valant 0 trajet.
   C'est ce qui fait passer le RMSE de 49,10 (M1) a 18,24 (M3).
2. **Hive face a Spark.** Meme fichier d'entree, meme regroupement : une requete Hive
   n'a pas abouti apres 14 minutes, l'agregation Spark a produit son resultat en moins
   d'une minute. Le moteur de Hive est Tez (pas MapReduce) : l'ecart ne peut donc pas
   etre attribue au seul cout de MapReduce. La VM n'avait qu'environ 2,5 Go de memoire
   libre, et la mesure est unique, non repetee.

## 5. Depannage

- Permission refusee (Ranger) sur les dossiers de sortie :
  `hdfs dfs -chmod -R o+rx /user/maria_dev/out_hourly_3m /user/maria_dev/out_flows_3m`
- Requete qui semble bloquee : `yarn application -list`, puis `yarn application -kill <id>`.
  Arreter une requete dans Data Analytics Studio n'arrete pas son application YARN.
- Avant de relancer un job : `hdfs dfs -rm -r -skipTrash <dossier_de_sortie>`.
- `free -m` : si le swap est utilise, la VM manque de RAM ; ce n'est pas la requete qui est fausse.

## 6. Environnement

HDP 3.0.1 en machine virtuelle mono-noeud (Hadoop 3.1.1, Hive 3.1.0 / Tez,
Spark 2.3.1), Python 2.7 pour les scripts MapReduce, Python 3 pour l'interface.

## 7. Limites et perspectives

- Un seul mois de test, un seul decoupage temporel et une seule ville.
- Entrainement sur l'ete, test sur la rentree : les changements de regime sont mal captes.
- Les erreurs sur les zones les plus chargees sont masquees par la moyenne globale.
- Pistes : encodage categoriel de la zone, forets plus profondes, saisonnalite,
  meteo et evenements.

