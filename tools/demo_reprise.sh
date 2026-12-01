#!/usr/bin/env bash
# Démonstration 3.3 : arrêt brutal de Spark, reprise via checkpoint, absence de doublons.
#   ./tools/demo_reprise.sh
# On photographie les fenêtres DÉFINITIVES (fin < maintenant - 90 s, donc derrière le
# watermark d'1 min) : elles ne peuvent plus changer. Après kill + reprise, leur nombre
# et la somme de leurs nb_mesures doivent être identiques, et aucun doublon de clé.
set -euo pipefail
cd "$(dirname "$0")/.."

mongo() { docker compose exec -T service-db mongosh iot --quiet --eval "$1"; }

T=$(mongo 'print(new Date(Date.now() - 90 * 1000).toISOString())')
SNAP="
const t = new Date('$T');
const fig = db.agregats.aggregate([{\$match: {fenetre_fin: {\$lte: t}}},
  {\$group: {_id: null, fenetres: {\$sum: 1}, somme_nb_mesures: {\$sum: '\$nb_mesures'}}}]).toArray()[0] || {};
const doublons = db.agregats.aggregate([
  {\$group: {_id: {c: '\$capteur_id', t: '\$type', d: '\$fenetre_debut'}, n: {\$sum: 1}}},
  {\$match: {n: {\$gt: 1}}}, {\$count: 'n'}]).toArray();
print(JSON.stringify({fenetres_definitives: fig.fenetres, somme_nb_mesures: fig.somme_nb_mesures,
           cles_en_doublon: doublons.length ? doublons[0].n : 0,
           agregats_total: db.agregats.countDocuments(), mesures_total: db.mesures.countDocuments(),
           dlq_total: db.dlq.countDocuments()}));"

echo "== Fenêtres définitives = fin <= $T"
echo "== AVANT le crash"; mongo "$SNAP" | tee /tmp/avant.json

CID=$(docker compose ps -q service-spark | head -1)
echo "== docker kill $CID (SIGKILL, pas d'arrêt propre)"; docker kill "$CID" >/dev/null
echo "== Spark arrêté 20 s pendant que le producteur continue d'écrire dans Kafka"; sleep 20
echo "== Redémarrage : reprise depuis le checkpoint (volume spark-checkpoints)"; docker start "$CID" >/dev/null
sleep 75
docker compose logs --since 100s service-spark | grep -E "slot|batch=" | head -8 || true

echo "== APRÈS la reprise"; mongo "$SNAP" | tee /tmp/apres.json
python3 - <<'PY'
import json
lire = lambda p: json.loads(open(p).read())
a, b = lire("/tmp/avant.json"), lire("/tmp/apres.json")
ok = (a["fenetres_definitives"] == b["fenetres_definitives"] and a["somme_nb_mesures"] == b["somme_nb_mesures"]
      and b["cles_en_doublon"] == 0)
print("\nRÉSULTAT :", "CONFORME — aucune perte, aucun doublon" if ok else "ÉCART", "| messages rattrapés :",
      b["mesures_total"] - a["mesures_total"])
PY
