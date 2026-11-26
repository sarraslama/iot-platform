# IoT Platform — pipeline temps réel et batch de mesures de capteurs

Plateforme de data engineering conteneurisée : **10 capteurs simulés × 3 grandeurs**
(température, humidité, vibration) → **Kafka** → **Spark Structured Streaming** (fenêtres
glissantes, watermark, détection d'anomalies) → **MongoDB** → **Airflow** (consolidation
quotidienne, contrôle qualité, export Parquet) → **API REST FastAPI**.

```
 service-producer ──▶ service-kafka ──▶ service-spark ──▶ service-db ──▶ service-airflow ──▶ data-lake/ (Parquet)
  10 capteurs x 3      iot.mesures       2 requêtes :       MongoDB 7     DAG 02:00 :
  1 mesure / 500 ms    6 partitions      [brut]  mesures,    mesures        extract >> quality_check
  clé = capteur_id     clé capteur_id            dlq, alertes agregats       >> consolidate >> export_parquet
                       KRaft             [agregats] 30s/10s alertes
                                          watermark 1 min    dlq          service-api (FastAPI :3001)
                                          upsert idempotent  consolid.    └─ service-proxy (Nginx :8081, bonus)
```

> 🚧 Projet en cours — avancement :
> - [x] Conteneurisation (Dockerfiles non-root, docker-compose KRaft, healthchecks, volumes)
> - [x] Ingestion Kafka (simulateur 10 capteurs x 3 types, clé `capteur_id`, topic 6 partitions)
> - [x] Script d'injection de cas limites (`tests/inject_edge_cases.py`)
> - [ ] Spark Structured Streaming (fenêtres, watermark, sink idempotent, DLQ, alertes)
> - [ ] Airflow (DAG de consolidation quotidienne) et API REST
> - [ ] ADR et réponses aux questions de réflexion

## Lancement


**Prérequis** : Docker ≥ 24 avec Compose v2, ~6 Go de RAM libres pour Docker.

```bash
git clone https://github.com/sarraslama/iot-platform.git
cd iot-platform
cp .env.example .env            # toutes les variables sont documentées dans ce fichier
docker compose up --build -d
docker compose ps               # attendre que tous les services soient "healthy" (~2 min)
```

| Accès | URL |
|---|---|
| API (Swagger) | http://localhost:3001/docs |
| API via Nginx (bonus) | http://localhost:8081/api/capteurs |
| Airflow | http://localhost:8080 — `admin` / `admin` (cf. `.env`) |
| MongoDB | `mongosh mongodb://localhost:27017/iot` |
| Kafka (depuis l'hôte) | `localhost:29092` |

Arrêt : `docker compose down` (les volumes sont conservés) — remise à zéro complète : `docker compose down -v`.

## Ingestion Kafka

```bash
# topic : 6 partitions
docker compose exec service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures
# consommation témoin d'une partition (clé = capteur_id)
docker compose exec service-kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic iot.mesures --partition 0 --offset latest --max-messages 9 --property print.key=true
# injection des cas limites (tardifs, désordre, doublons, malformés, anomalies)
docker compose run --rm service-tests tests/inject_edge_cases.py
```
