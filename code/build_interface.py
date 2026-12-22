# -*- coding: utf-8 -*-
# Construit une page HTML autonome (un seul fichier, sans serveur ni bibliotheque)
# a partir des predictions exportees par Spark.
# Usage : python build_interface.py predictions.csv [zones.csv] [interface.html]
# Compatible Python 2.7 et 3.x (le VM est en 2.7).
import io, sys, json, csv

if len(sys.argv) < 2:
    sys.stderr.write("usage: python build_interface.py predictions.csv [zones.csv] [interface.html]\n")
    sys.exit(1)

pred_path = sys.argv[1]
zones_path = sys.argv[2] if len(sys.argv) > 2 else ""
out_path = sys.argv[3] if len(sys.argv) > 3 else "interface.html"

def _split(line):
    """Separe une ligne selon le separateur present (TAB sinon virgule)."""
    sep = "\t" if "\t" in line else ","
    return [x.strip().strip('"') for x in line.rstrip("\n").split(sep)]

import os
if not os.path.exists(pred_path):
    sys.stderr.write("fichier introuvable : %s\n" % pred_path)
    sys.stderr.write("le produire avec :\n")
    sys.stderr.write("  hdfs dfs -getmerge /user/maria_dev/export_predictions predictions.csv\n")
    sys.exit(1)
if zones_path and not os.path.exists(zones_path):
    sys.stderr.write("fichier de zones introuvable : %s (les identifiants seront affiches)\n" % zones_path)
    zones_path = ""

names = {}
if zones_path:
    with io.open(zones_path, "r", encoding="utf-8") as f:
        for line in f:
            p = _split(line)
            if len(p) < 2:
                continue
            try:
                zid = int(p[0])
            except ValueError:
                continue                       # en-tete
            names[str(zid)] = p[2] if len(p) >= 4 else p[1]   # 4 colonnes : le nom est en 3e

cells = {}
dates = set()
n = 0
ignores = 0
with io.open(pred_path, "r", encoding="utf-8") as f:
    entete = f.readline()
    f.seek(0)
    colonnes = [c.lower() for c in _split(entete)]

    # Les noms de colonnes varient selon la version du script Spark :
    #   v4 (finale) : date,zone,hour,reel,pred
    #   v3 (ancienne): date,hour,zone,trips,prediction
    # On les reconnait par leur nom, quel que soit l'ordre.
    alias = {"date": ("date",),
             "zone": ("zone", "locationid", "location_id"),
             "hour": ("hour", "heure"),
             "reel": ("reel", "reel_trajets", "trips", "actual", "observe"),
             "pred": ("pred", "prediction", "predit", "prevision")}
    idx = {}
    for role, noms in alias.items():
        for i, c in enumerate(colonnes):
            if c in noms:
                idx[role] = i
                break

    if len(idx) == 5:
        premiere = 1                    # export avec en-tete reconnu
    else:
        idx = {"date": 0, "zone": 1, "hour": 2, "reel": 3, "pred": 4}
        premiere = 0                    # export sans en-tete : ordre de la v4
        print("colonnes non reconnues (%s), lecture positionnelle" % ", ".join(colonnes[:8]))

    for numero, line in enumerate(f):
        if numero < premiere:
            continue
        p = _split(line)
        if len(p) < 5:
            continue
        try:
            z = int(float(p[idx["zone"]]))
            h = int(float(p[idx["hour"]]))
            d = p[idx["date"]].strip()[:10]
            r = float(p[idx["reel"]])
            pr = float(p[idx["pred"]])
        except (KeyError, ValueError, IndexError):
            ignores += 1
            continue
        cells.setdefault("%d|%d" % (z, h), {})[d] = (r, pr)
        dates.add(d)
        n += 1

if not cells:
    sys.stderr.write("aucune ligne exploitable dans %s\n" % pred_path)
    sys.stderr.write("colonnes lues : %s\n" % ", ".join(colonnes[:8]))
    sys.stderr.write("attendu : date, zone, hour, reel, pred (ou trips/prediction)\n")
    sys.exit(2)

print("lignes lues   :", n)
print("lignes ignorees :", ignores)
print("zones         :", len(set(int(k.split("|")[0]) for k in cells)))
print("jours         :", len(dates))
print("noms de zones :", len(names), "(sans noms, les identifiants seront affiches)")

dates = sorted(dates)
data = {"dates": dates, "names": names, "cells": {}}
for key, series in cells.items():
    reel = []; pred = []
    for d in dates:
        v = series.get(d)
        if v is None:
            reel.append(None); pred.append(None)
        else:
            reel.append(round(v[0], 1)); pred.append(round(v[1], 1))
    data["cells"][key] = {"r": reel, "p": pred}

payload = json.dumps(data, separators=(",", ":"))
zones_sorted = sorted(set(int(k.split("|")[0]) for k in cells))

HTML = u"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8">
<title>Pr\u00e9vision de la demande - Hadoop / Spark MLlib</title>
<style>
*{box-sizing:border-box}
body{margin:0;font-family:-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif;background:#f4f6f9;color:#1c2b3a}
header{background:#17365d;color:#fff;padding:18px 26px}
header h1{margin:0;font-size:19px;font-weight:600}
header p{margin:4px 0 0;font-size:13px;opacity:.85}
.wrap{max-width:1080px;margin:22px auto;padding:0 18px}
.panel{background:#fff;border:1px solid #dbe3ec;border-radius:10px;padding:18px 20px;margin-bottom:18px}
.row{display:flex;gap:18px;flex-wrap:wrap}
label{display:block;font-size:12px;text-transform:uppercase;letter-spacing:.04em;color:#5a6b7d;margin-bottom:6px}
select{font-size:15px;padding:8px 10px;border:1px solid #c3d0de;border-radius:7px;background:#fff;min-width:260px}
.cards{display:flex;gap:14px;flex-wrap:wrap;margin-top:4px}
.card{flex:1 1 180px;background:#f8fafc;border:1px solid #e2e9f1;border-radius:9px;padding:12px 14px}
.card .k{font-size:12px;color:#5a6b7d;text-transform:uppercase;letter-spacing:.04em}
.card .v{font-size:26px;font-weight:650;margin-top:4px}
.card .u{font-size:12px;color:#7a8b9d;margin-top:2px}
svg{width:100%;height:320px;display:block}
.legend{font-size:12px;color:#5a6b7d;margin-top:6px}
.legend i{display:inline-block;width:18px;height:3px;vertical-align:middle;margin-right:6px;border-radius:2px}
table{border-collapse:collapse;width:100%;font-size:13px;margin-top:10px}
th,td{padding:6px 8px;border-bottom:1px solid #e8eef5;text-align:right}
th:first-child,td:first-child{text-align:left}
th{color:#5a6b7d;font-weight:600;font-size:12px;text-transform:uppercase;letter-spacing:.03em}
footer{text-align:center;color:#8595a6;font-size:12px;padding:10px 0 30px}
</style></head><body>
<header>
  <h1>Pr\u00e9vision de la demande de trajets en taxi</h1>
  <p>Mod\u00e8le M3 (for\u00eat al\u00e9atoire, historique d'une semaine) - ensemble de test : septembre 2026</p>
</header>
<div class="wrap">
  <div class="panel">
    <div class="row">
      <div><label>Zone de prise en charge</label><select id="zone"></select></div>
      <div><label>Heure</label><select id="hour"></select></div>
    </div>
  </div>
  <div class="panel">
    <div class="cards">
      <div class="card"><div class="k">Pr\u00e9diction moyenne</div><div class="v" id="mp">-</div><div class="u">trajets par jour</div></div>
      <div class="card"><div class="k">R\u00e9el moyen</div><div class="v" id="mr">-</div><div class="u">trajets par jour</div></div>
      <div class="card"><div class="k">Erreur absolue moyenne</div><div class="v" id="ma">-</div><div class="u">trajets</div></div>
      <div class="card"><div class="k">Jours affich\u00e9s</div><div class="v" id="mn">-</div><div class="u">septembre 2026</div></div>
    </div>
  </div>
  <div class="panel">
    <svg id="chart" viewBox="0 0 900 320" preserveAspectRatio="none"></svg>
    <div class="legend"><span><i style="background:#17365d"></i>R\u00e9el</span> &nbsp;&nbsp; <span><i style="background:#c05621"></i>Pr\u00e9dit</span></div>
  </div>
  <div class="panel">
    <label>D\u00e9tail des jours</label>
    <table id="tbl"><thead><tr><th>Date</th><th>R\u00e9el</th><th>Pr\u00e9dit</th><th>\u00c9cart</th></tr></thead><tbody></tbody></table>
  </div>
</div>
<footer>Donn\u00e9es : TLC Yellow Taxi Trip Records, juillet-septembre 2026 - pipeline HDFS / MapReduce / Hive / Spark MLlib</footer>
<script>
var DATA = __DATA__;
var zones = __ZONES__;
var zsel = document.getElementById('zone'), hsel = document.getElementById('hour');
function nameOf(z){ return (DATA.names[String(z)] ? DATA.names[String(z)] : 'Zone ' + z); }
for (var i=0;i<zones.length;i++){ var o=document.createElement('option'); o.value=zones[i]; o.text=zones[i]+' - '+nameOf(zones[i]); zsel.appendChild(o); }
for (var h=0;h<24;h++){ var o2=document.createElement('option'); o2.value=h; o2.text=(h<10?'0'+h:h)+':00'; hsel.appendChild(o2); }
hsel.value = 18;
function fmt(v,d){ return (v===null||v===undefined) ? '-' : v.toFixed(d===undefined?0:d); }
function draw(){
  var key = zsel.value + '|' + hsel.value, c = DATA.cells[key];
  var svg = document.getElementById('chart'); var W=900, H=320, L=52, R=12, T=14, B=34;
  while (svg.firstChild) svg.removeChild(svg.firstChild);
  if(!c){ document.getElementById('mp').textContent='-'; return; }
  var r=c.r, p=c.p, mx=0;
  for (var i=0;i<r.length;i++){ if(r[i]!==null && r[i]>mx) mx=r[i]; if(p[i]!==null && p[i]>mx) mx=p[i]; }
  mx = mx>0 ? mx*1.15 : 1;
  var n = r.length;
  function X(i){ return L + (n<=1?0:(W-L-R)*i/(n-1)); }
  function Y(v){ return T + (H-T-B)*(1 - v/mx); }
  function path(arr){
    var d='', started=false;
    for (var i=0;i<arr.length;i++){
      if(arr[i]===null){ started=false; continue; }
      d += (started?' L ':' M ') + X(i).toFixed(1) + ' ' + Y(arr[i]).toFixed(1);
      started=true;
    }
    return d;
  }
  var g = '';
  for (var t=0;t<=4;t++){
    var val = mx*t/4, y = Y(val);
    g += '<line x1="'+L+'" y1="'+y.toFixed(1)+'" x2="'+(W-R)+'" y2="'+y.toFixed(1)+'" stroke="#e8eef5" stroke-width="1"/>';
    g += '<text x="'+(L-8)+'" y="'+(y+4).toFixed(1)+'" font-size="11" fill="#7a8b9d" text-anchor="end">'+Math.round(val)+'</text>';
  }
  var step = Math.max(1, Math.round(n/8));
  for (var i=0;i<n;i+=step){
    g += '<text x="'+X(i).toFixed(1)+'" y="'+(H-B+18)+'" font-size="11" fill="#7a8b9d" text-anchor="middle">'+DATA.dates[i].slice(5)+'</text>';
  }
  g += '<path d="'+path(r)+'" fill="none" stroke="#17365d" stroke-width="2.2"/>';
  g += '<path d="'+path(p)+'" fill="none" stroke="#c05621" stroke-width="2.2" stroke-dasharray="6 4"/>';
  svg.innerHTML = g;
  var sr=0,sp=0,se=0,m=0;
  for (var i=0;i<n;i++){ if(r[i]!==null && p[i]!==null){ sr+=r[i]; sp+=p[i]; se+=Math.abs(r[i]-p[i]); m++; } }
  document.getElementById('mp').textContent = m? fmt(sp/m,1):'-';
  document.getElementById('mr').textContent = m? fmt(sr/m,1):'-';
  document.getElementById('ma').textContent = m? fmt(se/m,1):'-';
  document.getElementById('mn').textContent = m;
  var tb = document.querySelector('#tbl tbody'); tb.innerHTML='';
  for (var i=0;i<n;i++){
    if(r[i]===null && p[i]===null) continue;
    var tr = document.createElement('tr');
    var ec = (r[i]!==null && p[i]!==null) ? (p[i]-r[i]) : null;
    tr.innerHTML = '<td>'+DATA.dates[i]+'</td><td>'+fmt(r[i],1)+'</td><td>'+fmt(p[i],1)+'</td><td>'+(ec===null?'-':(ec>0?'+':'')+ec.toFixed(1))+'</td>';
    tb.appendChild(tr);
  }
}
zsel.onchange = draw; hsel.onchange = draw;
draw();
</script>
</body></html>
"""

html = (HTML.replace(u"__DATA__", payload)
            .replace(u"__ZONES__", json.dumps(zones_sorted)))

with io.open(out_path, "w", encoding="utf-8") as f:
    f.write(html)

sys.stdout.write("ok : %d lignes, %d cellules, %d jours -> %s\n" % (n, len(cells), len(dates), out_path))
