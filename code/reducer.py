#!/usr/bin/env python
# -*- coding: utf-8 -*-
# =====================================================================
# Reducer commun aux deux jobs : somme des 1 par cle.
# Hadoop trie les cles avant de les presenter au reducer, donc il suffit
# de cumuler tant que la cle ne change pas.
# Il sert aussi de combiner (agregation partielle cote map).
# =====================================================================
import sys

cur, total = None, 0
for line in sys.stdin:
    k, v = line.rstrip("\n").split("\t")
    if k == cur:
        total += int(v)          # meme cle : on cumule
    else:
        if cur is not None:
            print("%s\t%d" % (cur, total))   # cle precedente terminee
        cur, total = k, int(v)
if cur is not None:
    print("%s\t%d" % (cur, total))           # derniere cle
