# -*- coding: utf-8 -*-
# Modeles v4 : grille calendaire complete avant les decalages.
# Spark 2.3.1 / Python 2.7 (HDP 3.0.1)
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

SEP = chr(95)   # "_" sans risque de copier-coller
PATH = "/user/maria_dev/out_hourly_3m"

spark = SparkSession.builder.appName("modeles_v4").getOrCreate()
sc = spark.sparkContext

# ---------- 1. lecture de l'agregat MapReduce (k = date_heure_zone, trips) ----------
lines = sc.textFile(PATH).map(lambda l: l.split("\t")).filter(lambda p: len(p) >= 2)
print("DIAG premiere ligne :", lines.first())

obs = lines.map(lambda p: (p[0].split(SEP)[0], int(p[0].split(SEP)[1]), int(p[0].split(SEP)[2]), int(p[1]))) \
           .toDF(["d", "hour", "zone", "trips"])
obs = obs.withColumn("d", F.to_date("d"))
obs.cache()
print("lignes observees      :", obs.count())
print("total trajets         :", obs.agg(F.sum("trips")).first()[0])
print("jours distincts       :", obs.select("d").distinct().count())
print("zones distinctes      :", obs.select("zone").distinct().count())

# ---------- 2. diagnostic des trous (l'argument du rapport) ----------
nd = obs.select("d").distinct().count()
cells = obs.groupBy("zone", "hour").agg(F.count("*").alias("n"))
tot = cells.count()
gapped = cells.filter(F.col("n") < nd).count()
print("cellules (zone,heure) :", tot)
print("cellules avec au moins un jour manquant :", gapped,
      "soit", round(100.0 * gapped / tot, 1), "%")
print("jours manquants au total :", tot * nd - obs.count())

# ---------- 3. grille calendaire complete, trous = 0 ----------
hours = spark.createDataFrame([(h,) for h in range(24)], ["hour"])
grid = obs.select("d").distinct().crossJoin(hours).crossJoin(obs.select("zone").distinct())
full = grid.join(obs, ["d", "hour", "zone"], "left").na.fill(0, subset=["trips"])
full = full.withColumn("trips", F.col("trips").cast("int"))
full = full.withColumn("dow", F.dayofweek("d"))     # 1 = dimanche ... 7 = samedi
print("lignes grille complete:", full.count())

# ---------- 4. variables de decalage, maintenant sur le vrai calendrier ----------
w = Window.partitionBy("zone", "hour").orderBy("d")
full = full.withColumn("lag1",  F.lag("trips", 1).over(w))
full = full.withColumn("lag7",  F.lag("trips", 7).over(w))
full = full.withColumn("roll7", F.avg("trips").over(w.rowsBetween(-7, -1)))
full.cache()

CUT = F.lit("2026-09-01").cast("date")
base = full.na.drop(subset=["lag1", "lag7", "roll7"])
train = base.filter(F.col("d") < CUT).cache()
test  = base.filter(F.col("d") >= CUT).cache()
print("train :", train.count(), " test :", test.count())

# ---------- 5. metriques ----------
ev = RegressionEvaluator(labelCol="trips", predictionCol="prediction")
def score(p):
    out = []
    for m in ["rmse", "mae", "r2"]:
        ev.setMetricName(m)
        out.append(round(ev.evaluate(p), 4))
    return tuple(out)

# ---------- 6. M0 : moyenne historique (zone, heure) apprise sur le TRAIN ----------
mu = train.groupBy("zone", "hour").agg(F.avg("trips").alias("prediction"))
gm = train.agg(F.avg("trips")).first()[0]
p0 = test.join(mu, ["zone", "hour"], "left").na.fill(gm, subset=["prediction"])
print("M0", score(p0))

# ---------- 7. M1, M2, M3 : memes reglages ----------
def run(name, cols):
    asm = VectorAssembler(inputCols=cols, outputCol="features")
    rf = RandomForestRegressor(featuresCol="features", labelCol="trips",
                               numTrees=40, maxDepth=8, seed=42)
    m = rf.fit(asm.transform(train))
    p = m.transform(asm.transform(test))
    print(name, score(p))
    return m

m1 = run("M1", ["zone", "hour", "dow"])
m2 = run("M2", ["zone", "hour", "dow", "lag1"])
m3 = run("M3", ["zone", "hour", "dow", "lag1", "lag7", "roll7"])

# ---------- 8. importance des variables du modele final ----------
cols3 = ["zone", "hour", "dow", "lag1", "lag7", "roll7"]
print("--- importance M3 ---")
imp = sorted(zip(cols3, list(m3.featureImportances)), key=lambda x: -x[1])
for c, v in imp:
    print(c, round(v, 4))

print("somme =", round(sum(list(m3.featureImportances)), 4))

# ---------- 8 bis. sauvegarde des modeles dans HDFS ----------
# Objectif : ne plus jamais avoir a reentrainer pour reconstruire l'interface.
# M0 n'est pas un objet Spark ML (c'est une moyenne par zone/heure) : on le
# sauvegarde comme table. M1, M2, M3 sont des RandomForestRegressionModel.
RACINE_MODELES = "/user/maria_dev/models"

for nom, mod in [("m1", m1), ("m2", m2), ("m3", m3)]:
    chemin = RACINE_MODELES + "/" + nom
    mod.write().overwrite().save(chemin)
    print("modele sauve :", nom, "->", chemin)

# M0 : la table des moyennes (zone, heure) apprises sur le train
(mu.write.mode("overwrite")
   .option("header", "true")
   .csv(RACINE_MODELES + "/m0_moyennes_zone_heure"))
print("modele sauve : m0 (table) ->", RACINE_MODELES + "/m0_moyennes_zone_heure")

# la moyenne globale utilisee pour remplir les cellules inconnues
(spark.createDataFrame([(float(gm),)], ["moyenne_globale"])
      .coalesce(1).write.mode("overwrite")
      .option("header", "true")
      .csv(RACINE_MODELES + "/m0_moyenne_globale"))
print("modele sauve : m0 (moyenne globale) ->", RACINE_MODELES + "/m0_moyenne_globale")
print("SAUVEGARDE OK ->", RACINE_MODELES)
# ---------- 9. export des predictions du modele final (pour l'interface de demo) ----------
# Une ligne par cellule (zone, heure, jour) du jeu de test, avec le reel et le predit.
asm3 = VectorAssembler(inputCols=cols3, outputCol="features")
p3 = m3.transform(asm3.transform(test))
p3 = p3.select(F.col("d").cast("string").alias("date"),
               F.col("zone").cast("int").alias("zone"),
               F.col("hour").cast("int").alias("hour"),
               F.col("trips").cast("int").alias("reel"),
               F.round(F.col("prediction"), 2).alias("pred"))
print("export :", p3.count(), "lignes")
(p3.coalesce(1).write
   .option("header", "true")
   .option("delimiter", ",")
   .mode("overwrite")
   .csv("/user/maria_dev/export_predictions"))
print("EXPORT OK -> /user/maria_dev/export_predictions")
print("DONE")
