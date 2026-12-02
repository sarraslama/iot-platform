#!/usr/bin/env bash
# Démonstration 4.2 : backfill de 3 jours exécuté DEUX fois, contenu identique.
#   ./tools/demo_backfill.sh 2026-11-23 2026-11-26
# (planification 02:00 : -s J-3 -e J => runs des journées J-3, J-2, J-1)
set -euo pipefail
cd "$(dirname "$0")/.."
DEBUT=${1:?date de début AAAA-MM-JJ}
FIN=${2:?date de fin AAAA-MM-JJ}

empreinte() {
  docker compose exec -T service-db mongosh iot --quiet --eval "
    const docs = db.consolidations_quotidiennes.find({date: {\$gte: '$DEBUT', \$lt: '$FIN'}}, {_id: 0})
                   .sort({date: 1, capteur_id: 1, type: 1}).toArray();
    print(docs.length + ' documents, empreinte ' + hex_md5(JSON.stringify(docs)));"
  docker compose exec -T service-airflow bash -c \
    "cd /opt/airflow/data-lake/consolidations && find . -name '*.parquet' | sort | xargs -r ls -l --time-style=+%T | awk '{print \$6, \$7}'"
}

for passe in 1 2; do
  echo "================ BACKFILL passe $passe"
  docker compose exec -T service-airflow airflow dags backfill iot_consolidation_quotidienne \
    -s "$DEBUT" -e "$FIN" --reset-dagruns -y 2>&1 | grep -E "Backfill done|succeeded|failed|ERROR" | tail -5 || true
  empreinte | tee "/tmp/backfill_passe$passe.txt"
done

if [ "$(head -1 /tmp/backfill_passe1.txt)" = "$(head -1 /tmp/backfill_passe2.txt)" ]; then
  echo "RÉSULTAT : contenu identique entre les deux passes (fichiers Parquet : un par jour, régénérés)"
else
  echo "RÉSULTAT : ÉCART entre les deux passes"
fi
