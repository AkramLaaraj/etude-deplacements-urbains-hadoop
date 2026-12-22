# -*- coding: utf-8 -*-
# =============================================================================
# nettoyage.py -- NYC TLC Yellow Taxi : Parquet -> un TSV par mois
# -----------------------------------------------------------------------------
# Ce script est execute sur le poste de travail (Windows, Python 3 + pandas),
# avant tout traitement Hadoop : il transforme les fichiers mensuels bruts
# yellow_tripdata_2026-XX.parquet en fichiers texte trips_2026-XX.tsv, un par
# mois, au format attendu par les mappers (6 colonnes, sans en-tete).
#
# Chaque filtre est applique dans un ordre fixe et son effet est compte, pour
# que la perte d'information soit mesurable et justifiable dans le rapport :
#   n0 -> n1 : trajets hors du mois du fichier
#   n1 -> n2 : durees aberrantes (negatives, nulles ou > 24 h)
#   n2 -> n3 : distances nulles ou negatives
#   n3 -> n4 : zones inconnues (264 et 265 = "Unknown")
# Le fichier brut n'est jamais modifie : il reste la reference.
# =============================================================================

import glob, re
import pandas as pd

# Seules ces sept colonnes sont lues dans le Parquet : les autres (taux,
# pourboires, peages...) ne servent ni a l'agregation ni aux modeles.
# Lire moins de colonnes reduit fortement la memoire necessaire.
COLS = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance",
        "passenger_count", "PULocationID", "DOLocationID", "total_amount"]

# Une ligne du journal par mois : (mois, n0, n1, n2, n3, n4)
rows = []

# Traitement mois par mois : chaque fichier est independant, ce qui permet de
# relancer un seul mois sans refaire les huit autres.
for path in sorted(glob.glob("yellow_tripdata_2026-*.parquet")):

    # Le mois est deduit du nom du fichier (ex. "2026-07"), il servira a la
    # fois a filtrer les dates et a nommer le TSV de sortie.
    ym = re.search(r"(\d{4}-\d{2})", path).group(1)
    start = pd.Timestamp(ym + "-01")
    end = start + pd.offsets.MonthBegin(1)

    df = pd.read_parquet(path, columns=COLS)
    n0 = len(df)

    # Filtre 1 -- appartenance au mois. Les fichiers TLC contiennent quelques
    # trajets dates d'autres mois (erreurs de saisie, par exemple 2001-01-01) :
    # les garder fausserait l'analyse par heure et par jour.
    df = df[(df["tpep_pickup_datetime"] >= start) & (df["tpep_pickup_datetime"] < end)]
    n1 = len(df)

    # Filtre 2 -- duree du trajet. Une duree negative correspond a une heure
    # d'arrivee anterieure au depart (erreur du compteur) ; une duree de plus
    # de 24 h n'est pas un trajet urbain.
    duree = (df["tpep_dropoff_datetime"] - df["tpep_pickup_datetime"]).dt.total_seconds()
    df = df[(duree > 0) & (duree < 24 * 3600)]
    n2 = len(df)

    # Filtre 3 -- distance strictement positive : une distance nulle signale un
    # trajet non effectue ou un compteur qui n'a pas tourne.
    df = df[df["trip_distance"] > 0]
    n3 = len(df)

    # Filtre 4 -- zones valides. Le referentiel compte 263 zones ; les codes
    # 264 et 265 signifient "Unknown" et ne correspondent a aucun quartier :
    # les garder creerait deux zones fantomes dans le classement.
    df = df[df["PULocationID"].between(1, 263) & df["DOLocationID"].between(1, 263)]
    n4 = len(df)

    # Format de sortie : les six colonnes utilisees par les jobs MapReduce,
    # dans cet ordre precis (le mapper lit la colonne 0 = date+heure,
    # la colonne 1 = zone de depart, la colonne 2 = zone d'arrivee).
    out = df[["tpep_pickup_datetime", "PULocationID", "DOLocationID",
              "passenger_count", "trip_distance", "total_amount"]].copy()

    # La date est ecrite en texte ("2026-07-01 08:30:00") : c'est ce format que
    # le mapper decoupe ensuite (10 premiers caracteres = jour, 11-13 = heure).
    out["tpep_pickup_datetime"] = out["tpep_pickup_datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")

    # TSV sans en-tete et sans index : un fichier de donnees pur, pret pour
    # "hdfs dfs -put" puis pour Hadoop Streaming.
    out.to_csv("trips_%s.tsv" % ym, sep="\t", header=False, index=False)

    print(ym, n0, n1, n2, n3, n4)
    rows.append((ym, n0, n1, n2, n3, n4))

# Journal du nettoyage : il permet de verifier, mois par mois, combien de
# trajets chaque filtre a retires, et de retrouver le total final.
log = pd.DataFrame(rows, columns=["month", "original", "in_month", "duration_ok", "distance_ok", "final"])
log.to_csv("cleaning_log.csv", index=False)
print(log)
print("TOTAL final:", log["final"].sum())
