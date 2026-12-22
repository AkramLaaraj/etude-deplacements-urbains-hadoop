#!/usr/bin/env python
# -*- coding: utf-8 -*-
# =====================================================================
# Job 2 - Flux origine -> destination : nombre de trajets pour chaque couple de zones
# Entree : meme TSV que le Job 1.
# Sortie : cle = zone_depart_zone_arrivee (ex. 79_68), valeur = 1
# =====================================================================
import sys

for line in sys.stdin:
    f = line.rstrip("\n").split("\t")
    if len(f) < 6:
        continue
    # f[1] = zone de depart, f[2] = zone d'arrivee
    print("%s_%s\t1" % (f[1], f[2]))
