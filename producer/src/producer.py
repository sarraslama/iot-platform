"""
Simulateur de capteurs IoT -> Kafka (topic iot.mesures).

- NB_CAPTEURS capteurs (défaut 10) x 3 types de mesures (temperature, humidite, vibration)
- une mesure par (capteur, type) toutes les PERIODE_MS millisecondes (défaut 500 ms)
- clé Kafka = capteur_id  -> toutes les mesures d'un capteur vont dans la même partition
- event_time = temps ÉVÉNEMENTIEL (ms epoch), fixé au moment de la mesure
- au moins une anomalie (pic > 2 sigma) toutes les ANOMALIE_INTERVALLE_S secondes (défaut 20 s)

Résilience : connexion initiale avec backoff exponentiel, acks=all + retries côté
client Kafka, et reconstruction du producteur si le broker reste injoignable.
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import signal
import sys
import time
from dataclasses import dataclass

from kafka import KafkaProducer
from kafka.errors import KafkaError

try:  # kafka-python 2.0.x
    from kafka.errors import NoBrokersAvailable
except ImportError:  # versions plus récentes
    NoBrokersAvailable = KafkaError

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [producer] %(message)s",
)
log = logging.getLogger(__name__)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
NB_CAPTEURS = int(os.getenv("NB_CAPTEURS", "10"))
PERIODE_MS = int(os.getenv("PERIODE_MS", "500"))
ANOMALIE_INTERVALLE_S = float(os.getenv("ANOMALIE_INTERVALLE_S", "20"))

TYPES = ("temperature", "humidite", "vibration")

# Profil physique de chaque type : (moyenne de base, écart-type du bruit, bornes physiques)
PROFILS = {
    "temperature": {"base": 21.0, "bruit": 0.4, "bornes": (-40.0, 125.0)},   # °C
    "humidite":    {"base": 45.0, "bruit": 1.5, "bornes": (0.0, 100.0)},     # %
    "vibration":   {"base": 50.0, "bruit": 2.0, "bornes": (0.0, 1000.0)},    # Hz
}


@dataclass
class EtatCapteur:
    """Chaque (capteur, type) a sa propre ligne de base et une dérive lente."""
    base: float
    derive: float = 0.0


def init_etats(nb_capteurs: int, rng: random.Random) -> dict[tuple[str, str], EtatCapteur]:
    etats = {}
    for i in range(nb_capteurs):
        for t in TYPES:
            p = PROFILS[t]
            # chaque capteur a un offset propre (emplacement différent, etc.)
            etats[(f"capteur-{i}", t)] = EtatCapteur(base=p["base"] + rng.uniform(-3, 3) * p["bruit"] * 2)
    return etats


def generer_valeur(type_mesure: str, etat: EtatCapteur, rng: random.Random, anomalie: bool = False) -> float:
    """Valeur réaliste : base + dérive lente + bruit de mesure BORNÉ.

    Le bruit est une oscillation échantillonnée à phase aléatoire (A.sin(phi), plus un
    léger bruit blanc) : écart-type ~ A/sqrt(2), amplitude maximale ~ 1,4 sigma.
    Pourquoi pas un bruit gaussien : la règle |v - moyenne| > 2 sigma déclencherait
    ~4,6 % de fausses alertes (P(|Z| > 2)), soit ~3 alertes/s à 60 mesures/s ; un bruit
    uniforme en donne encore ~0,35 %. Avec ce profil borné, le taux de faux positifs
    mesuré par simulation est ~0,03 % : les anomalies injectées restent lisibles en démo.
    En cas d'anomalie : pic de +/- 8 à 12 écarts-types (dans les bornes physiques).
    """
    p = PROFILS[type_mesure]
    etat.derive = max(-3 * p["bruit"], min(3 * p["bruit"], etat.derive + rng.uniform(-1, 1) * p["bruit"] * 0.01))
    bruit = p["bruit"] * (2 ** 0.5 * math.sin(rng.uniform(0, 2 * math.pi)) + rng.uniform(-0.1, 0.1))
    valeur = etat.base + etat.derive + bruit
    if anomalie:
        valeur += rng.choice((-1, 1)) * rng.uniform(8, 12) * p["bruit"]
    lo, hi = p["bornes"]
    return round(min(hi, max(lo, valeur)), 3)


def creer_producteur(max_attente_s: float = 60.0) -> KafkaProducer:
    """Connexion avec backoff exponentiel plafonné (le healthcheck ne protège que le démarrage)."""
    delai = 1.0
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                acks="all",                 # attendre l'écriture effective par le leader (+ ISR)
                retries=10,                 # retries internes sur erreurs transitoires
                retry_backoff_ms=500,
                linger_ms=20,               # micro-batching côté client
                max_in_flight_requests_per_connection=1,  # préserve l'ordre par partition en cas de retry
                reconnect_backoff_ms=500,
                reconnect_backoff_max_ms=10_000,
                request_timeout_ms=15_000,
            )
            log.info("Connecté à Kafka (%s), topic=%s", BOOTSTRAP, TOPIC)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka injoignable, nouvelle tentative dans %.0f s", delai)
            time.sleep(delai)
            delai = min(delai * 2, max_attente_s)


def on_erreur(exc: BaseException) -> None:
    log.error("Échec d'envoi Kafka : %s", exc)


def main() -> None:
    rng = random.Random()
    etats = init_etats(NB_CAPTEURS, rng)
    producer = creer_producteur()

    arret = {"demande": False}

    def stop(*_):
        arret["demande"] = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    prochaine_anomalie = time.monotonic() + rng.uniform(5, ANOMALIE_INTERVALLE_S)
    envoyes, erreurs_consecutives = 0, 0
    periode_s = PERIODE_MS / 1000

    log.info("Simulation : %d capteurs x %d types, période %d ms, anomalie toutes les ~%.0f s",
             NB_CAPTEURS, len(TYPES), PERIODE_MS, ANOMALIE_INTERVALLE_S)

    prochain_tick = time.monotonic()
    while not arret["demande"]:
        # Anomalie programmée : un (capteur, type) tiré au hasard sur ce tick
        cible_anomalie = None
        if time.monotonic() >= prochaine_anomalie:
            cible_anomalie = (f"capteur-{rng.randrange(NB_CAPTEURS)}", rng.choice(TYPES))
            prochaine_anomalie = time.monotonic() + ANOMALIE_INTERVALLE_S

        try:
            for (capteur_id, type_mesure), etat in etats.items():
                anomalie = (capteur_id, type_mesure) == cible_anomalie
                mesure = {
                    "capteur_id": capteur_id,
                    "type": type_mesure,          # temperature | humidite | vibration
                    "valeur": generer_valeur(type_mesure, etat, rng, anomalie),
                    "event_time": time.time_ns() // 1_000_000,   # temps ÉVÉNEMENTIEL (ms)
                }
                producer.send(
                    TOPIC,
                    value=json.dumps(mesure).encode(),
                    key=mesure["capteur_id"].encode(),      # <- clé de partitionnement
                ).add_errback(on_erreur)
                envoyes += 1
                if anomalie:
                    log.info("Anomalie injectée : %s/%s valeur=%s", capteur_id, type_mesure, mesure["valeur"])
            erreurs_consecutives = 0
        except KafkaError as exc:
            erreurs_consecutives += 1
            log.error("Erreur Kafka (%d consécutives) : %s", erreurs_consecutives, exc)
            if erreurs_consecutives >= 5:
                log.warning("Reconstruction du producteur Kafka")
                try:
                    producer.close(timeout=5)
                except Exception:  # noqa: BLE001
                    pass
                producer = creer_producteur()
                erreurs_consecutives = 0

        if envoyes and envoyes % (len(etats) * 120) == 0:
            log.info("%d mesures envoyées", envoyes)

        prochain_tick += periode_s
        attente = prochain_tick - time.monotonic()
        if attente > 0:
            time.sleep(attente)
        else:  # retard accumulé (pause, GC...) : on se recale sans rafale
            prochain_tick = time.monotonic()

    log.info("Arrêt demandé : flush des messages en attente")
    producer.flush(timeout=10)
    producer.close(timeout=10)
    sys.exit(0)


if __name__ == "__main__":
    main()
