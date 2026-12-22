# -*- coding: utf-8 -*-
# =============================================================================
# figures.py -- reproduit les figures 2 a 7 de l'article
# -----------------------------------------------------------------------------
# Entrees (a produire depuis le sandbox, voir README section 2.8) :
#   hourly.tsv  : sortie du Job 1, "date_heure_zone <TAB> nb_trajets"
#                 hdfs dfs -getmerge /user/maria_dev/out_hourly_3m hourly.tsv
#   flows.tsv   : sortie du Job 2, "zone_depart_zone_arrivee <TAB> nb_trajets"
#                 hdfs dfs -getmerge /user/maria_dev/out_flows_3m flows.tsv
#   zones.csv   : referentiel des zones (locationid, zone), celui-la est bien un CSV
#                 (beeline --outputformat=csv2 ecrit des virgules)
#                 beeline --outputformat=csv2 -e "SELECT locationid, zone FROM zones" > zones.csv
#
# Les deux sorties de MapReduce sont des TSV : les jobs ecrivent "cle<TAB>valeur".
# getmerge ne fait que recopier les part-00000 de chaque dossier dans un seul
# fichier local, il ne cree aucune donnee nouvelle.
#
# Sorties : fig2_demande_par_mois.png, fig3_demande_par_heure.png,
#           fig4_top10_zones.png, fig5_top15_flux.png,
#           fig6_erreur_modeles.png, fig7_importance_variables.png
#
# Les figures 6 et 7 ne dependent pas de l'agregat : leurs valeurs sont celles
# imprimees par script_modeles_v4.py (RMSE, MAE, R2 des quatre modeles et
# importance des six variables du modele M3). Elles sont ecrites ici pour que
# les figures soient reproductibles sans relancer Spark.
#
#   python figures.py
# =============================================================================
import csv
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker

ESPACE = " "          # separateur de milliers a l'affichage ("56 672")
TEAL   = "#1F7A6E"    # barres des figures 3
ROUGE  = "#B03A2E"    # barre du pic, figure 3
BROUI  = "#8B2E2E"    # premiere zone, figure 4
VERT   = "#1F6B45"    # autres zones / importance
BLEU   = "#3B7DD8"    # flux, figure 5
BLEU_F = "#2C5F9E"    # RMSE, figure 6
BLEU_C = "#8FC3E8"    # MAE, figure 6

def fmt(n):
    """Nombre avec separateur de milliers : 423117 -> "423 117"."""
    return "{:,.0f}".format(n).replace(",", ESPACE)

def lire(path):
    """Lit un fichier a deux colonnes (TAB ou virgule) : cle, valeur."""
    out = []
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            p = line.split("\t") if "\t" in line else line.split(",")
            if len(p) < 2:
                continue
            try:
                out.append((p[0].strip().strip('"'), float(p[1])))
            except ValueError:
                continue      # ligne d'en-tete
    return out

def lire_zones(path):
    """Referentiel des zones -> {locationid: nom}.

    Deux formats sont acceptes :
      - 2 colonnes  : locationid, zone               (sortie de beeline csv2)
      - 4 colonnes  : locationid, borough, zone, service_zone   (zones.tsv de HDFS)
    Le separateur est detecte ligne par ligne (TAB ou virgule), les en-tetes
    et les lignes non numeriques sont ignores.
    """
    d = {}
    with open(path) as f:
        for line in f:
            line = line.rstrip("\n")
            if not line.strip():
                continue
            sep = "\t" if "\t" in line else ","
            p = [x.strip().strip('"') for x in line.split(sep)]
            if len(p) < 2:
                continue
            try:
                zid = int(p[0])
            except ValueError:
                continue                      # en-tete "locationid,zone"
            nom = p[2] if len(p) >= 4 else p[1]   # 4 colonnes : le nom est en 3e
            d[zid] = nom
    return d

# ---------- lecture de l'agregat MapReduce ----------
hourly = lire("hourly.tsv")
print("lignes lues :", len(hourly))

par_heure, par_zone, par_mois = {}, {}, {}
for k, trips in hourly:
    d, h, z = k.split("_")
    par_heure[int(h)] = par_heure.get(int(h), 0) + trips
    z = int(z)
    par_zone[z] = par_zone.get(z, 0) + trips
    par_mois[d[:7]] = par_mois.get(d[:7], 0) + trips

total = sum(par_heure.values())
print("total trajets :", fmt(total))
if int(total) != 10149050:
    print("ATTENTION : le total devrait etre 10 149 050. Verifier que hourly.tsv")
    print("contient bien les trois mois et rien de plus (doublons de getmerge ?).")

# ---------- figure 2 : demande journaliere moyenne par mois ----------
jours = {"2026-07": 31, "2026-08": 31, "2026-09": 30}
mois = sorted(par_mois)
moyennes = [par_mois[m] / jours.get(m, 30) for m in mois]
noms = {"2026-07": "Juillet", "2026-08": "Août", "2026-09": "Septembre"}
labels = [noms.get(m, m) for m in mois]
couleurs = [BLEU] * (len(mois) - 1) + [ROUGE]

fig, ax = plt.subplots(figsize=(4.0, 3.0), dpi=200)
b = ax.bar(labels, moyennes, color=couleurs, width=0.62)
for r, v in zip(b, moyennes):
    ax.text(r.get_x() + r.get_width()/2, v + 2000, fmt(v), ha="center",
            va="bottom", fontsize=8)
ax.set_ylim(0, max(moyennes) * 1.18)
ax.set_ylabel("Trajets par jour", fontsize=8)
ax.set_title("Demande journalière moyenne par mois", fontsize=9)
ax.tick_params(labelsize=8)
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(
    lambda x, p: fmt(x) if x else "0"))
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.tight_layout()
fig.savefig("fig2_demande_par_mois.png")
plt.close(fig)
print("fig2 :", [fmt(v) for v in moyennes])

# ---------- figure 3 : demande selon l'heure ----------
heures = sorted(par_heure)
valeurs = [par_heure[h] for h in heures]
pic = heures[valeurs.index(max(valeurs))]

fig, ax = plt.subplots(figsize=(4.6, 3.1), dpi=200)
coul = [ROUGE if h == pic else TEAL for h in heures]
b = ax.bar(heures, valeurs, color=coul, width=0.8)
for r, v, h in zip(b, valeurs, heures):
    if h == pic:
        ax.text(r.get_x() + r.get_width()/2, v + 8000, fmt(v), ha="center",
                va="bottom", fontsize=8, color=ROUGE, fontweight="bold")
ax.set_xticks(range(0, 24, 3))
ax.set_xlabel("Heure de la journée", fontsize=8)
ax.set_ylabel("Trajets sur la période", fontsize=8)
ax.set_title("Demande selon l'heure de la journée", fontsize=9)
ax.tick_params(labelsize=8)
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(
    lambda x, p: fmt(x) if x else "0"))
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.tight_layout()
fig.savefig("fig3_demande_par_heure.png")
plt.close(fig)
print("fig3 : pic", pic, "h =", fmt(max(valeurs)))

# ---------- figure 4 : dix zones les plus frequentes ----------
import os
fichier_zones = "zones.csv" if os.path.exists("zones.csv") else "zones.tsv"
zones = lire_zones(fichier_zones)
print("zones lues :", len(zones), "dans", fichier_zones)
if not zones:
    print("ATTENTION : aucune zone lue. Les figures 4 et 5 afficheront les identifiants.")
    print("Verifier la premiere ligne du fichier :")
    print(open(fichier_zones).readline()[:120])
else:
    exemple = sorted(zones.items())[:2]
    print("exemple :", exemple)
top = sorted(par_zone.items(), key=lambda x: -x[1])[:10]
etiquettes = [zones.get(z, "zone %d" % z) for z, _ in top][::-1]
valeurs = [v for _, v in top][::-1]

fig, ax = plt.subplots(figsize=(5.4, 3.2), dpi=200)
coul = [VERT] * len(valeurs)
coul[-1] = BROUI
ax.barh(etiquettes, valeurs, color=coul, height=0.68)
for i, v in enumerate(valeurs):
    ax.text(v + max(valeurs) * 0.015, i, fmt(v), va="center", fontsize=7.5)
ax.set_xlim(0, max(valeurs) * 1.22)
ax.set_xlabel("Nombre de trajets", fontsize=8)
ax.set_title("Les 10 zones les plus fréquentées", fontsize=9)
ax.tick_params(labelsize=7.5)
ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(
    lambda x, p: fmt(x) if x else "0"))
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.tight_layout()
fig.savefig("fig4_top10_zones.png")
plt.close(fig)
print("fig4 :", list(zip(etiquettes[::-1][:3], [fmt(v) for v in valeurs[::-1][:3]])))

# ---------- figure 5 : top 15 des flux ----------
flows = lire("flows.tsv")
paires = {}
for k, v in flows:
    paires[k] = paires.get(k, 0) + v
top = sorted(paires.items(), key=lambda x: -x[1])[:15]
noms_flux = []
for k, _ in top:
    pu, do = k.split("_")
    noms_flux.append("%s \u2192 %s" % (zones.get(int(pu), pu), zones.get(int(do), do)))
valeurs = [v for _, v in top][::-1]
etiquettes = noms_flux[::-1]

fig, ax = plt.subplots(figsize=(6.0, 3.6), dpi=200)
ax.barh(etiquettes, valeurs, color=BLEU, height=0.7)
for i, v in enumerate(valeurs):
    ax.text(v + max(valeurs) * 0.012, i, fmt(v), va="center", fontsize=7)
ax.set_xlim(0, max(valeurs) * 1.18)
ax.set_xlabel("Nombre de trajets (juillet – septembre 2026)", fontsize=8)
ax.set_title("Top 15 des flux origine-destination", fontsize=9)
ax.tick_params(labelsize=6.5)
ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(
    lambda x, p: fmt(x) if x else "0"))
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.tight_layout()
fig.savefig("fig5_top15_flux.png")
plt.close(fig)
print("fig5 :", fmt(valeurs[-1]), "premier flux")

# ---------- figure 6 : erreur des quatre modeles ----------
modeles = ["M0\nmoyenne\nhistorique", "M1\nforêt\nsans décalage",
           "M2\nhist.\n1 jour", "M3\nhist.\n7 jours"]
rmse = [21.16, 49.10, 20.19, 18.24]
mae = [6.52, 24.31, 6.35, 5.28]
x = range(len(modeles))
fig, ax = plt.subplots(figsize=(4.2, 3.2), dpi=200)
b1 = ax.bar([i - 0.19 for i in x], rmse, width=0.38, color=BLEU_F, label="RMSE")
b2 = ax.bar([i + 0.19 for i in x], mae, width=0.38, color=BLEU_C, label="MAE")
for barres in (b1, b2):
    for r in barres:
        ax.text(r.get_x() + r.get_width()/2, r.get_height() + 0.8,
                "%.1f" % r.get_height(), ha="center", va="bottom", fontsize=7.5)
ax.set_xticks(list(x))
ax.set_xticklabels(modeles, fontsize=7)
ax.set_ylabel("Erreur (trajets)", fontsize=8)
ax.set_ylim(0, 56)
ax.set_title("Erreur de prévision par modèle", fontsize=9)
ax.legend(fontsize=7.5, frameon=False, loc="upper left")
ax.tick_params(labelsize=7.5)
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.tight_layout()
fig.savefig("fig6_erreur_modeles.png")
plt.close(fig)

# ---------- figure 7 : importance des variables (M3) ----------
variables = ["décalage 7 j", "moyenne 7 j", "décalage 1 j",
             "zone", "heure", "jour de la semaine"]
importance = [37.7, 30.6, 28.9, 1.1, 1.1, 0.7]
fig, ax = plt.subplots(figsize=(5.0, 2.8), dpi=200)
ax.barh(variables[::-1], importance[::-1], color=VERT, height=0.6)
for i, v in enumerate(importance[::-1]):
    ax.text(v + 0.6, i, "%.1f %%" % v, va="center", fontsize=7.5)
ax.set_xlim(0, 44)
ax.set_xlabel("Importance relative (%)", fontsize=8)
ax.set_title("Importance des variables (forêt aléatoire, modèle M3)", fontsize=9)
ax.tick_params(labelsize=8)
for s in ("top", "right"):
    ax.spines[s].set_visible(False)
fig.tight_layout()
fig.savefig("fig7_importance_variables.png")
plt.close(fig)
print("figures 6 et 7 ecrites")
