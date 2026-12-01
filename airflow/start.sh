#!/usr/bin/env bash
# Démarrage tout-en-un (un seul conteneur, contrainte « six services ») :
# migration de la base de métadonnées, compte admin, scheduler en tâche de fond,
# webserver au premier plan. Le scheduler est relancé s'il s'arrête.
set -euo pipefail

airflow db migrate

airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname Admin --lastname IoT --role Admin --email admin@example.com 2>/dev/null \
  || echo "Utilisateur ${AIRFLOW_ADMIN_USER:-admin} déjà présent"

(
  while true; do
    airflow scheduler || echo "Scheduler arrêté (code $?), redémarrage dans 5 s"
    sleep 5
  done
) &

exec airflow webserver --port 8080
