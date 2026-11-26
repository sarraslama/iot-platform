#!/usr/bin/env python3
"""
Injection volontaire de cas limites dans le topic iot.mesures.

Scénarios (chacun sur un capteur de test dédié pour rendre l'observation exacte) :

  1. tardifs     capteur-test-tardif   retards de 5 à 45 s   -> DOIVENT être intégrés (watermark 1 min)
                                       + retards de 100 et 150 s -> DOIVENT être écartés des agrégats
                                         (mais restent dans les mesures brutes)
  2. desordre    capteur-test-desordre event_time non monotone (ordre d'envoi mélangé)
                                       -> intégrés normalement : le fenêtrage repose sur event_time
  3. doublons    capteur-test-doublon  chaque message publié deux fois (octets identiques)
                                       -> neutralisés (dropDuplicates + upsert sur clé métier)
  4. malformes   capteur-test-malforme JSON invalide, champ manquant, valeur non numérique, ...
                                       -> collection dlq, le job ne crashe pas
  5. anomalies   capteur-0..           pics > 2 sigma sur de vrais capteurs -> collection alertes

Chaque exécution porte un run_id. La trace (JSON lines) est écrite dans tests/traces/
et peut être vérifiée ensuite avec tests/verifier_cas_limites.py.

Usage (dans le réseau Docker) :
    docker compose run --rm service-tests tests/inject_edge_cases.py
    docker compose run --rm service-tests tests/inject_edge_cases.py --scenarios malformes doublons
Depuis l'hôte :
    KAFKA_BOOTSTRAP=localhost:29092 python tests/inject_edge_cases.py
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
TRACES_DIR = Path(__file__).resolve().parent / "traces"

SCENARIOS = ("tardifs", "desordre", "doublons", "malformes", "anomalies")


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class Injecteur:
    def __init__(self, run_id: str, trace_path: Path):
        self.run_id = run_id
        self.trace_path = trace_path
        self.trace = trace_path.open("a", encoding="utf-8")
        self.producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", retries=5, linger_ms=5)
        self.nb = 0

    def envoyer(self, scenario: str, payload: bytes, key: str, attendu: str, extra: dict | None = None) -> None:
        meta = self.producer.send(TOPIC, value=payload, key=key.encode()).get(timeout=15)
        self.nb += 1
        ligne = {
            "run_id": self.run_id,
            "scenario": scenario,
            "envoye_le": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "partition": meta.partition,
            "offset": meta.offset,
            "cle": key,
            "payload": payload.decode("utf-8", errors="replace"),
            "attendu": attendu,
        }
        if extra:
            ligne.update(extra)
        self.trace.write(json.dumps(ligne, ensure_ascii=False) + "\n")
        print(f"  [{scenario:<9}] p{meta.partition}@{meta.offset:<8} {attendu:<38} {ligne['payload'][:90]}")

    def mesure(self, capteur: str, type_: str, valeur, event_time: int) -> dict:
        return {"capteur_id": capteur, "type": type_, "valeur": valeur,
                "event_time": event_time, "source": f"inject:{self.run_id}"}

    # ------------------------------------------------------------------ scénarios
    def tardifs(self) -> None:
        capteur, t0 = "capteur-test-tardif", now_ms()
        for retard_s in (5, 15, 25, 35, 45):
            m = self.mesure(capteur, "temperature", round(20 + random.random(), 3), t0 - retard_s * 1000)
            self.envoyer("tardifs", json.dumps(m).encode(), capteur,
                         f"INTEGRE (retard {retard_s}s < watermark)", {"retard_s": retard_s, "event_time": m["event_time"]})
        for retard_s in (100, 150):
            m = self.mesure(capteur, "temperature", round(20 + random.random(), 3), t0 - retard_s * 1000)
            self.envoyer("tardifs", json.dumps(m).encode(), capteur,
                         f"ECARTE des agregats (retard {retard_s}s)", {"retard_s": retard_s, "event_time": m["event_time"]})

    def desordre(self) -> None:
        capteur, t0 = "capteur-test-desordre", now_ms()
        event_times = [t0 - i * 2000 for i in range(10)]        # 10 mesures sur 20 s
        random.shuffle(event_times)                               # ordre d'envoi non monotone
        for et in event_times:
            m = self.mesure(capteur, "humidite", round(45 + random.random(), 3), et)
            self.envoyer("desordre", json.dumps(m).encode(), capteur, "INTEGRE (fenetre selon event_time)",
                         {"event_time": et})

    def doublons(self) -> None:
        capteur, t0 = "capteur-test-doublon", now_ms()
        for i in range(5):
            m = self.mesure(capteur, "vibration", round(50 + random.random(), 3), t0 - i * 1000)
            brut = json.dumps(m).encode()
            self.envoyer("doublons", brut, capteur, "ORIGINAL", {"event_time": m["event_time"]})
            self.envoyer("doublons", brut, capteur, "DOUBLON -> neutralise", {"event_time": m["event_time"]})

    def malformes(self) -> None:
        capteur, t = "capteur-test-malforme", now_ms()
        marque = f"inject:{self.run_id}"
        cas = [
            ("json_invalide", f'{{"capteur_id": "{capteur}", "type": "temperature", "valeur": 21.5, "source": "{marque}"'),
            ("json_invalide", f"ceci n'est pas du JSON {marque}"),
            ("json_non_objet", json.dumps([capteur, "temperature", 21.5, marque])),
            ("champ_manquant:valeur", json.dumps({"capteur_id": capteur, "type": "temperature", "event_time": t, "source": marque})),
            ("champ_manquant:capteur_id", json.dumps({"type": "humidite", "valeur": 40.2, "event_time": t, "source": marque})),
            ("champ_manquant:event_time", json.dumps({"capteur_id": capteur, "type": "humidite", "valeur": 40.2, "source": marque})),
            ("champ_manquant:type", json.dumps({"capteur_id": capteur, "valeur": 40.2, "event_time": t, "source": marque})),
            ("valeur_non_numerique", json.dumps({"capteur_id": capteur, "type": "vibration", "valeur": "abc", "event_time": t, "source": marque})),
            ("valeur_non_numerique", json.dumps({"capteur_id": capteur, "type": "vibration", "valeur": "NaN", "event_time": t, "source": marque})),
            ("type_inconnu", json.dumps({"capteur_id": capteur, "type": "pression", "valeur": 1013, "event_time": t, "source": marque})),
            ("event_time_invalide", json.dumps({"capteur_id": capteur, "type": "temperature", "valeur": 21.0, "event_time": "hier", "source": marque})),
        ]
        for raison, payload in cas:
            self.envoyer("malformes", payload.encode(), capteur, f"DLQ ({raison})", {"raison_attendue": raison})

    def anomalies(self, nb: int = 3) -> None:
        # Pics très au-dessus du bruit normal (cf. profils du producteur), dans les bornes physiques
        pics = {"temperature": 21.0 + 8.0, "humidite": 45.0 + 20.0, "vibration": 50.0 + 30.0}
        for i in range(nb):
            capteur = f"capteur-{random.randrange(10)}"
            type_ = random.choice(list(pics))
            m = self.mesure(capteur, type_, pics[type_], now_ms())
            self.envoyer("anomalies", json.dumps(m).encode(), capteur, "ALERTE attendue (|v-moy| > 2 sigma)",
                         {"event_time": m["event_time"]})
            time.sleep(1)

    def fermer(self) -> None:
        self.producer.flush()
        self.producer.close()
        self.trace.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scenarios", nargs="+", choices=SCENARIOS, default=list(SCENARIOS))
    parser.add_argument("--anomalies", type=int, default=3, help="nombre de pics injectés")
    args = parser.parse_args()

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    try:
        TRACES_DIR.mkdir(parents=True, exist_ok=True)
        trace_path = TRACES_DIR / f"inject_{run_id}.jsonl"
        trace_path.touch()
    except OSError:
        trace_path = Path("/tmp") / f"inject_{run_id}.jsonl"

    print(f"== Injection de cas limites  run_id={run_id}  bootstrap={BOOTSTRAP}  topic={TOPIC}")
    print(f"== Trace : {trace_path}\n")
    inj = Injecteur(run_id, trace_path)
    try:
        for s in args.scenarios:
            print(f"-- Scénario {s}")
            if s == "anomalies":
                inj.anomalies(args.anomalies)
            else:
                getattr(inj, s)()
            print()
    finally:
        inj.fermer()

    print(f"== {inj.nb} messages injectés. Attendre ~1 à 2 minutes (watermark), puis :")
    print(f"   docker compose run --rm service-tests tests/verifier_cas_limites.py {trace_path.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
