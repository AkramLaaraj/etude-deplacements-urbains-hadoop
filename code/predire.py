# -*- coding: utf-8 -*-
# Regeneration des predictions SANS reentrainement.
# Charge le modele M3 sauvegarde dans HDFS et reecrit predictions.csv.
# Spark 2.3.1 / Python 2.7 (HDP 3.0.1)
#
# Usage :
#   spark-submit predire.py
# Resultat : predictions.csv dans le dossier courant (date,zone,hour,reel,pred)

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressionModel
from pyspark.ml.evaluation import RegressionEvaluator

SEP = chr(95)   # "_"
PATH = "/user/maria_dev/out_hourly_3m"
MODELE = "/user/maria_dev/models/m3"

spark = SparkSession.builder.appName("predire_m3").getOrCreate()
sc = spark.sparkContext

# la date de coupure ne peut etre construite qu'apres la creation de la session Spark
CUT = F.lit("2026-09-01").cast("date")

# ---------- 1. meme lecture que script_modeles_v4.py ----------
lines = sc.textFile(PATH).map(lambda l: l.split("\t")).filter(lambda p: len(p) >= 2)
obs = lines.map(lambda p: (p[0].split(SEP)[0], int(p[0].split(SEP)[1]), int(p[0].split(SEP)[2]), int(p[1]))) \
           .toDF(["d", "hour", "zone", "trips"])
obs = obs.withColumn("d", F.to_date("d"))

# ---------- 2. meme grille calendaire complete ----------
# Meme resultat que dans script_modeles_v4.py, mais sans double crossJoin :
# un crossJoin entre deux DataFrames de 200 partitions en cree 40 000, et chaque
# action lance alors 40 000 taches minuscules (c'est ce qui rendait le job lent).
# Ici on force une seule partition de chaque cote avant de croiser.
heures = [F.lit(h) for h in range(24)]
dates = obs.select("d").distinct().coalesce(1).withColumn("hour", F.explode(F.array(heures)))
zones = obs.select("zone").distinct().coalesce(1)
grid = dates.crossJoin(zones)          # 1 x 1 partition = 574 080 lignes

full = grid.join(obs, ["d", "hour", "zone"], "left").na.fill(0, subset=["trips"])
full = full.withColumn("trips", F.col("trips").cast("int"))
full = full.withColumn("dow", F.dayofweek("d"))

# ---------- 3. memes variables de decalage ----------
w = Window.partitionBy("zone", "hour").orderBy("d")
full = full.withColumn("lag1",  F.lag("trips", 1).over(w))
full = full.withColumn("lag7",  F.lag("trips", 7).over(w))
full = full.withColumn("roll7", F.avg("trips").over(w.rowsBetween(-7, -1)))
# Le crossJoin cree un tres grand nombre de partitions (200 x 200) : chaque
# action lancerait alors des dizaines de milliers de taches minuscules.
# On rassemble en 200 partitions avant de cacher.
full = full.repartition(200).cache()

test = full.na.drop(subset=["lag1", "lag7", "roll7"]).filter(F.col("d") >= CUT)
test = test.cache()          # materialise le jeu de test une seule fois
print("lignes a predire :", test.count())

# ---------- 4. chargement du modele sauvegarde ----------
m3 = RandomForestRegressionModel.load(MODELE)
print("modele charge :", MODELE)

cols3 = ["zone", "hour", "dow", "lag1", "lag7", "roll7"]
asm3 = VectorAssembler(inputCols=cols3, outputCol="features")
p3 = m3.transform(asm3.transform(test)).cache()

# ---------- 5. controle : les metriques doivent retomber sur celles de l'article ----------
ev = RegressionEvaluator(labelCol="trips", predictionCol="prediction")
print("RMSE :", round(ev.evaluate(p3), 4), " MAE :", round(ev.evaluate(p3, {ev.metricName: "mae"}), 4))

# ---------- 6. ecriture de predictions.csv ----------
lignes = (p3.select(F.col("d").cast("string").alias("date"),
                    F.col("zone").cast("int").alias("zone"),
                    F.col("hour").cast("int").alias("hour"),
                    F.col("trips").cast("int").alias("reel"),
                    F.round(F.col("prediction"), 2).alias("pred"))
            .orderBy("date", "zone", "hour")
            .collect())

f = open("predictions.csv", "w")
f.write("date,zone,hour,reel,pred\n")
for r in lignes:
    f.write("%s,%d,%d,%d,%s\n" % (r["date"], r["zone"], r["hour"], r["reel"], r["pred"]))
f.close()
print("predictions.csv ecrit :", len(lignes), "lignes")
print("DONE")
