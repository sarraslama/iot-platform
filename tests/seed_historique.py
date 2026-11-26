#!/usr/bin/env python3
"""
Génère un historique de mesures pour des journées passées, afin de pouvoir
démontrer le backfill Airflow (le flux temps réel ne contient que "aujourd'hui").

Les messages passent par Kafka, comme les mesures temps réel : ils sont donc
stockés dans la collection `mesures` par le job Spark (écriture brute, sans
watermark), mais écartés des agrégats fenêtrés (trop en retard) — c'est le
comportement attendu et un bon exemple de divergence batch / streaming.

Exemple : 3 jours passés, une mesure par (capteur, type) toutes les 60 s
  -> 10 x 3 x 1440 = 43 200 mesures par jour (seuil de qualité : >= 1 000)

    docker compose run --rm service-tests tests/seed_historique.py --jours 3
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
PROFILS = {"temperature": (21.0, 0.4), "humidite": (45.0, 1.5), "vibration": (50.0, 2.0)}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--jours", type=int, default=3, help="nombre de jours passés à générer (J-1 .. J-n)")
    p.add_argument("--pas-s", type=int, default=60, help="pas de temps entre deux mesures d'un même (capteur, type)")
    p.add_argument("--capteurs", type=int, default=10)
    args = p.parse_args()

    rng = random.Random(42)  # reproductible
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", linger_ms=50, batch_size=256 * 1024)
    aujourd_hui = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    total = 0
    for j in range(args.jours, 0, -1):
        debut = aujourd_hui - timedelta(days=j)
        n = 0
        for s in range(0, 86400, args.pas_s):
            t = debut + timedelta(seconds=s)
            et = int(t.timestamp() * 1000)
            cycle = math.sin(2 * math.pi * s / 86400)  # cycle jour/nuit
            for i in range(args.capteurs):
                for type_, (base, bruit) in PROFILS.items():
                    v = base + (i - args.capteurs / 2) * bruit * 0.5 + cycle * bruit * 3 + rng.gauss(0, bruit)
                    msg = {"capteur_id": f"capteur-{i}", "type": type_, "valeur": round(v, 3),
                           "event_time": et, "source": "seed_historique"}
                    producer.send(TOPIC, value=json.dumps(msg).encode(), key=msg["capteur_id"].encode())
                    n += 1
        producer.flush()
        total += n
        print(f"{debut.date()} : {n} mesures envoyées")
    producer.close()
    print(f"Total : {total} mesures. Une fois ingérées par Spark, lancer par exemple :")
    print(f"  docker compose exec service-airflow airflow dags backfill iot_consolidation_quotidienne "
          f"-s {(aujourd_hui - timedelta(days=args.jours)).date()} -e {aujourd_hui.date()}")
    print("  (planification 02:00 : -e <aujourd'hui> à minuit inclut le run du dernier jour, J-1 02:00)")


if __name__ == "__main__":
    main()
