#!/usr/bin/env python
# -*- coding: utf-8 -*-
# =====================================================================
# Job 1 - Agregation horaire : nombre de trajets par (date, heure, zone de depart)
# Entree  : TSV sans en-tete, 6 colonnes
#           0 date/heure de prise en charge (YYYY-MM-DD HH:MM:SS)
#           1 zone de depart (PULocationID)   2 zone d'arrivee (DOLocationID)
#           3 passagers   4 distance   5 montant total
# Sortie  : cle = date_heure_zone (ex. 2026-07-01_08_79), valeur = 1
# Python 2.7 (le sandbox HDP 3.0.1 n'a pas python3).
# =====================================================================
import sys

for line in sys.stdin:
    f = line.rstrip("\n").split("\t")
    # On ignore les lignes incompletes ou dont la date est trop courte :
    # sans au moins 13 caracteres (YYYY-MM-DD HH), on ne peut pas extraire l'heure.
    if len(f) < 6 or len(f[0]) < 13:
        continue
    # f[0][:10] = la date, f[0][11:13] = l'heure, f[1] = la zone de depart.
    # Le reducer fera la somme de tous les 1 pour une meme cle.
    print("%s_%s_%s\t1" % (f[0][:10], f[0][11:13], f[1]))
