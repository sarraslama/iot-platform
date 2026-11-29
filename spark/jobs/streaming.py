"""
Job Spark Structured Streaming : iot.mesures (Kafka) -> MongoDB

Deux requêtes de streaming, chacune avec son propre checkpoint :

  [brut]      Kafka -> parsing/validation -> mesures (upsert idempotent)
                                          -> dlq     (messages malformés, upsert sur topic-partition-offset)
                                          -> détection d'anomalies (référence = fenêtre précédente complète)
  [agregats]  Kafka -> parsing -> watermark(event_time, 1 min) -> dropDuplicates
              -> fenêtres glissantes 30 s / pas 10 s par (capteur_id, type)
              -> agregats (upsert sur la clé métier capteur_id, type, fenetre_debut)

Garanties : lecture at-least-once (offsets dans le checkpoint, rejoués après crash)
          + écritures idempotentes (upsert sur clé déterministe) = effectively-once.

Passage à l'échelle : chaque instance réserve un « slot » (bail MongoDB) et ne lit
que les partitions p telles que p % SPARK_INSTANCES == slot. Comme la clé Kafka est
capteur_id, toutes les mesures d'un capteur sont dans une seule partition, donc
traitées par une seule instance : les fenêtres d'un capteur ne sont jamais coupées.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from pymongo.errors import BulkWriteError, DuplicateKeyError, PyMongoError

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# --------------------------------------------------------------------------- config
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/iot")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
SPARK_INSTANCES = max(1, int(os.getenv("SPARK_INSTANCES", "1")))
WATERMARK = os.getenv("WATERMARK", "1 minute")
FENETRE, PAS = "30 seconds", "10 seconds"
FENETRE_MS, PAS_MS = 30_000, 10_000
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "5 seconds")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "20000"))
HEARTBEAT_FILE = Path(os.getenv("HEARTBEAT_FILE", "/tmp/spark-heartbeat"))

TYPES_VALIDES = ("temperature", "humidite", "vibration")
SEUIL_SIGMA = 2.0                 # |v - moyenne| > 2 sigma
MIN_OBS_REFERENCE = 5             # pas de détection si la fenêtre de référence a < 5 observations
DELAI_COMPLETUDE_MS = int(os.getenv("DELAI_COMPLETUDE_MS", "20000"))  # cf. _passe_detection
FUTUR_TOLERE_MS = 5 * 60_000      # event_time > maintenant + 5 min => DLQ (protège le watermark)
BAIL_TTL_S = int(os.getenv("BAIL_TTL_S", "20"))

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s [spark-job] %(message)s")
log = logging.getLogger("streaming")


def utc_ms(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def maintenant() -> datetime:
    return datetime.now(timezone.utc)


# =========================================================================== parsing
# Tous les champs sont lus en chaîne : on contrôle ensuite nous-mêmes le typage,
# ce qui permet de distinguer « champ manquant » et « valeur non numérique ».
SCHEMA = StructType([
    StructField("capteur_id", StringType()),
    StructField("type", StringType()),
    StructField("valeur", StringType()),
    StructField("event_time", StringType()),
    StructField("source", StringType()),
    StructField("_corrupt", StringType()),
])


def parser(kafka_df: DataFrame) -> DataFrame:
    """Entrée : colonnes Kafka (value, partition, offset, timestamp).
    Sortie : une ligne par message avec `raison` = NULL si valide, sinon motif de rejet."""
    j = F.from_json(F.col("raw"), SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"})
    df = (kafka_df
          .select(F.col("value").cast("string").alias("raw"), F.col("partition"), F.col("offset"),
                  F.col("timestamp").alias("kafka_ts"))
          .withColumn("j", j)
          .withColumn("trim", F.ltrim(F.coalesce(F.col("raw"), F.lit(""))))
          .withColumn("valeur_d", F.col("j.valeur").cast("double"))
          .withColumn("event_time_ms", F.col("j.event_time").cast("double").cast("long")))

    raison = (
        F.when(F.col("raw").isNull() | (F.col("trim") == ""), F.lit("message_vide"))
         .when(F.col("trim").startswith("[") | F.col("trim").rlike(r"^(-?[0-9]|\"|true|false|null)"),
               F.lit("json_non_objet"))          # JSON valide mais pas un objet (tableau, scalaire)
         .when(F.col("j").isNull() | F.col("j._corrupt").isNotNull() | ~F.col("trim").startswith("{"),
               F.lit("json_invalide"))
         .when(F.col("j.capteur_id").isNull() | (F.trim(F.col("j.capteur_id")) == ""), F.lit("champ_manquant:capteur_id"))
         .when(F.col("j.type").isNull(), F.lit("champ_manquant:type"))
         .when(F.col("j.valeur").isNull(), F.lit("champ_manquant:valeur"))
         .when(F.col("j.event_time").isNull(), F.lit("champ_manquant:event_time"))
         .when(~F.col("j.type").isin(*TYPES_VALIDES), F.lit("type_inconnu"))
         .when(F.col("valeur_d").isNull() | F.isnan("valeur_d")
               | F.col("valeur_d").isin(float("inf"), float("-inf")), F.lit("valeur_non_numerique"))
         .when(F.col("event_time_ms").isNull() | (F.col("event_time_ms") <= 0), F.lit("event_time_invalide"))
         .when(F.col("event_time_ms") > (F.unix_timestamp(F.current_timestamp()) * 1000 + FUTUR_TOLERE_MS),
               F.lit("event_time_futur"))
    )
    return (df
            .withColumn("raison", raison)
            .select("raw", "partition", "offset", "kafka_ts", "raison",
                    F.col("j.capteur_id").alias("capteur_id"),
                    F.col("j.type").alias("type"),
                    F.col("valeur_d").alias("valeur"),
                    "event_time_ms",
                    F.expr("timestamp_millis(event_time_ms)").alias("event_time"),
                    F.col("j.source").alias("source")))


def agregats(parsed: DataFrame) -> DataFrame:
    """Fenêtres glissantes 30 s / 10 s sur le temps ÉVÉNEMENTIEL, par (capteur_id, type)."""
    valides = parsed.where(F.col("raison").isNull())
    return (valides
            .withWatermark("event_time", WATERMARK)
            # doublons stricts : même (capteur, type, event_time). event_time fait partie
            # de la clé, donc l'état de déduplication est purgé derrière le watermark.
            .dropDuplicates(["capteur_id", "type", "event_time"])
            .groupBy(F.col("capteur_id"), F.col("type"),
                     F.window(F.col("event_time"), FENETRE, PAS))
            .agg(F.avg("valeur").alias("moyenne"),
                 F.min("valeur").alias("minimum"),
                 F.max("valeur").alias("maximum"),
                 F.stddev("valeur").alias("ecart_type"),       # stddev = stddev_samp
                 F.count("*").alias("nb_mesures"))
            .select("capteur_id", "type",
                    F.expr("unix_millis(window.start)").alias("debut_ms"),
                    F.expr("unix_millis(window.end)").alias("fin_ms"),
                    "moyenne", "minimum", "maximum", "ecart_type", "nb_mesures"))


# =========================================================================== MongoDB
def assurer_index(db) -> None:
    """Idempotent : (re)crée les index requis au démarrage."""
    db.agregats.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", ASCENDING)],
                             unique=True, name="uniq_capteur_type_fenetre")
    db.agregats.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", DESCENDING)],
                             name="api_capteur_type_fenetre_desc")
    db.mesures.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("event_time", DESCENDING)],
                            name="capteur_type_time")
    db.mesures.create_index([("event_time", ASCENDING)], name="event_time")
    db.mesures.create_index([("partition", ASCENDING), ("ctrl", ASCENDING), ("event_time", ASCENDING)],
                            name="detection_en_attente", partialFilterExpression={"ctrl": False})
    db.alertes.create_index([("statut", ASCENDING), ("event_time", DESCENDING)], name="statut_time")
    db.alertes.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("statut", ASCENDING)],
                            name="capteur_type_statut")
    db.dlq.create_index([("horodatage", ASCENDING)], name="horodatage")


def bulk_idempotent(coll, ops: list, libelle: str) -> None:
    """bulk_write non ordonné ; une erreur E11000 (course entre deux upserts sur la
    même clé) signifie que le document existe déjà : c'est le résultat voulu."""
    if not ops:
        return
    for debut in range(0, len(ops), 5000):
        lot = ops[debut:debut + 5000]
        try:
            coll.bulk_write(lot, ordered=False)
        except BulkWriteError as exc:
            autres = [e for e in exc.details.get("writeErrors", []) if e.get("code") != 11000]
            if autres:
                raise
            log.debug("%s : %d conflits d'upsert ignorés", libelle, len(exc.details["writeErrors"]))


class MongoSink:
    def __init__(self, db, partitions: list[int]):
        self.db = db
        self.partitions = partitions
        self.max_event_ms = 0          # max event_time vu par la requête [brut]
        self.progression_agg_ms = 0    # début de la fenêtre la plus récente écrite par [agregats]

    # ------------------------------------------------------------- requête [brut]
    def ecrire_brut(self, batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()            # borné par maxOffsetsPerTrigger
        ingere = maintenant()
        mesures, dlq, vus = [], [], set()
        for r in rows:
            if r.raison is None:
                _id = f"{r.capteur_id}|{r.type}|{r.event_time_ms}"
                if _id in vus:              # doublon dans le même micro-batch
                    continue
                vus.add(_id)
                self.max_event_ms = max(self.max_event_ms, r.event_time_ms)
                doc = {"_id": _id, "capteur_id": r.capteur_id, "type": r.type, "valeur": r.valeur,
                       "event_time": utc_ms(r.event_time_ms), "event_time_ms": r.event_time_ms,
                       "partition": r.partition, "offset": r.offset,
                       "kafka_ts": r.kafka_ts.replace(tzinfo=timezone.utc) if r.kafka_ts else None,
                       "ingere_le": ingere, "ctrl": False}
                if r.source:
                    doc["source"] = r.source
                # $setOnInsert : un doublon (ou un rejeu) ne modifie jamais la mesure existante
                mesures.append(UpdateOne({"_id": _id}, {"$setOnInsert": doc}, upsert=True))
            else:
                _id = f"{KAFKA_TOPIC}-{r.partition}-{r.offset}"
                doc = {"_id": _id, "raw": r.raw, "raison": r.raison, "horodatage": ingere,
                       "topic": KAFKA_TOPIC, "partition": r.partition, "offset": r.offset,
                       "kafka_ts": r.kafka_ts.replace(tzinfo=timezone.utc) if r.kafka_ts else None}
                dlq.append(UpdateOne({"_id": _id}, {"$setOnInsert": doc}, upsert=True))

        bulk_idempotent(self.db.mesures, mesures, "mesures")
        bulk_idempotent(self.db.dlq, dlq, "dlq")
        nb_alertes, nb_resolues = self._passe_detection()
        battement()
        if rows:
            log.info("[brut] batch=%d messages=%d mesures=%d dlq=%d alertes+=%d resolues+=%d",
                     batch_id, len(rows), len(mesures), len(dlq), nb_alertes, nb_resolues)

    # --------------------------------------------------------- détection (3.2)
    def _passe_detection(self) -> tuple[int, int]:
        """Contrôle des mesures en attente dont la fenêtre de référence est COMPLÈTE.

        Pour une mesure v à l'instant t, la fenêtre de référence est la fenêtre de
        30 s qui se termine juste avant le pas de 10 s contenant t :
            ref = [floor10(t) - 30 s, floor10(t))       -> ne contient jamais v
        On ne contrôle v que lorsque l'horizon a dépassé t, avec
            horizon = min(progression [brut], progression [agregats]) - DELAI_COMPLETUDE
        La requête [agregats] a alors déjà traité toutes les mesures arrivées à l'heure
        jusqu'à t + DELAI : la fenêtre de référence est complète.
        """
        # Les deux requêtes tournent en parallèle : l'horizon suit la plus lente des deux,
        # pour ne jamais contrôler une mesure dont la fenêtre de référence n'est pas écrite.
        progression = min(self.max_event_ms, self.progression_agg_ms)
        if not progression:
            return 0, 0
        horizon_ms = progression - DELAI_COMPLETUDE_MS
        limite = 50_000
        en_attente = list(self.db.mesures.find(
            {"ctrl": False, "partition": {"$in": self.partitions}, "event_time": {"$lt": utc_ms(horizon_ms)}},
            {"capteur_id": 1, "type": 1, "valeur": 1, "event_time_ms": 1, "partition": 1, "source": 1},
        ).sort("event_time", ASCENDING).limit(limite))
        if not en_attente:
            nb_resolues = self._resoudre_alertes(horizon_ms)
            return 0, nb_resolues

        # Chargement groupé des fenêtres de référence nécessaires
        refs: dict[tuple, set] = {}
        for m in en_attente:
            debut = (m["event_time_ms"] // PAS_MS) * PAS_MS - FENETRE_MS
            refs.setdefault((m["capteur_id"], m["type"]), set()).add(utc_ms(debut))
        fenetres = {}
        for (c, t), debuts in refs.items():
            for a in self.db.agregats.find({"capteur_id": c, "type": t, "fenetre_debut": {"$in": list(debuts)}}):
                fenetres[(c, t, a["fenetre_debut"].replace(tzinfo=timezone.utc))] = a

        alertes = []
        for m in en_attente:
            debut = utc_ms((m["event_time_ms"] // PAS_MS) * PAS_MS - FENETRE_MS)
            ref = fenetres.get((m["capteur_id"], m["type"], debut))
            if ref is None or ref["nb_mesures"] < MIN_OBS_REFERENCE:
                continue                      # pas assez d'observations : aucune détection
            sigma = ref.get("ecart_type") or 0.0
            if sigma == 0:
                continue                      # signal constant : aucune alerte
            ecart = abs(m["valeur"] - ref["moyenne"])
            if ecart > SEUIL_SIGMA * sigma:
                _id = m["_id"]                # 1 alerte max par mesure (rejeu idempotent)
                alertes.append(UpdateOne({"_id": _id}, {"$setOnInsert": {
                    "_id": _id, "capteur_id": m["capteur_id"], "type": m["type"], "partition": m["partition"],
                    "valeur": m["valeur"], "event_time": utc_ms(m["event_time_ms"]),
                    "event_time_ms": m["event_time_ms"],
                    "reference": {"fenetre_debut": debut, "fenetre_fin": debut + timedelta(milliseconds=FENETRE_MS),
                                  "moyenne": ref["moyenne"], "ecart_type": sigma, "nb_mesures": ref["nb_mesures"]},
                    "ecart_sigma": round(ecart / sigma, 3), "seuil_sigma": SEUIL_SIGMA,
                    "statut": "active", "cree_le": maintenant(), "resolue_le": None,
                    **({"source": m["source"]} if m.get("source") else {}),
                }}, upsert=True))
        bulk_idempotent(self.db.alertes, alertes, "alertes")

        ids = [m["_id"] for m in en_attente]
        for i in range(0, len(ids), 10_000):
            self.db.mesures.update_many({"_id": {"$in": ids[i:i + 10_000]}}, {"$set": {"ctrl": True}})

        # Si la limite est atteinte, des mesures plus récentes restent à contrôler :
        # on ne peut pas encore affirmer qu'une fenêtre est « propre ».
        nb_resolues = self._resoudre_alertes(horizon_ms) if len(en_attente) < limite else 0
        return len(alertes), nb_resolues

    def _resoudre_alertes(self, horizon_ms: int) -> int:
        """Une alerte passe à « resolue » dès qu'une fenêtre complète de 30 s, postérieure
        à la dernière valeur hors seuil du couple (capteur_id, type), a été entièrement
        contrôlée sans nouvelle valeur hors seuil."""
        nb = 0
        actives = self.db.alertes.aggregate([
            {"$match": {"statut": "active", "partition": {"$in": self.partitions}}},
            {"$group": {"_id": {"c": "$capteur_id", "t": "$type"}, "derniere_ms": {"$max": "$event_time_ms"}}},
        ])
        for a in actives:
            debut_propre = (a["derniere_ms"] // PAS_MS) * PAS_MS + PAS_MS   # 1re fenêtre sans l'anomalie
            fin_propre = debut_propre + FENETRE_MS
            if fin_propre <= horizon_ms:
                res = self.db.alertes.update_many(
                    {"capteur_id": a["_id"]["c"], "type": a["_id"]["t"], "statut": "active",
                     "event_time_ms": {"$lte": a["derniere_ms"]}},
                    {"$set": {"statut": "resolue", "resolue_le": maintenant(),
                              "fenetre_resolution": {"debut": utc_ms(debut_propre), "fin": utc_ms(fin_propre)}}})
                nb += res.modified_count
        return nb

    # ---------------------------------------------------------- requête [agregats]
    def ecrire_agregats(self, batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.collect()
        maj = maintenant()
        ops = []
        for r in rows:
            cle = {"capteur_id": r.capteur_id, "type": r.type, "fenetre_debut": utc_ms(r.debut_ms)}
            ops.append(UpdateOne(cle, {"$set": {
                **cle, "fenetre_fin": utc_ms(r.fin_ms),
                "moyenne": r.moyenne, "minimum": r.minimum, "maximum": r.maximum,
                "ecart_type": r.ecart_type, "nb_mesures": r.nb_mesures, "maj_le": maj,
            }}, upsert=True))
        bulk_idempotent(self.db.agregats, ops, "agregats")
        if rows:
            # floor10(dernier event_time traité) = début de la fenêtre la plus récente
            self.progression_agg_ms = max(self.progression_agg_ms, max(r.debut_ms for r in rows))
        battement()
        if rows:
            log.info("[agregats] batch=%d fenetres_mises_a_jour=%d", batch_id, len(rows))


def battement() -> None:
    try:
        HEARTBEAT_FILE.touch()
    except OSError:
        pass


# ================================================================ slots / scaling
class Bail:
    """Réservation d'un slot k parmi SPARK_INSTANCES via un bail MongoDB renouvelé.
    Identité = hostname du conteneur : elle est conservée après un docker kill +
    redémarrage, donc l'instance récupère immédiatement son propre slot (et son checkpoint)."""

    def __init__(self, db, nb_instances: int):
        self.coll = db.spark_instances
        self.n = nb_instances
        self.moi = socket.gethostname()
        self.slot: int | None = None
        self.perdu = threading.Event()

    def _tenter(self, k: int) -> bool:
        now = maintenant()
        try:
            self.coll.find_one_and_update(
                {"_id": f"n{self.n}-slot{k}", "$or": [{"holder": self.moi}, {"expire_le": {"$lt": now}}]},
                {"$set": {"holder": self.moi, "expire_le": now + timedelta(seconds=BAIL_TTL_S), "renouvele_le": now}},
                upsert=True)
            return True
        except DuplicateKeyError:
            return False                      # slot tenu par une autre instance vivante

    def acquerir(self) -> int:
        attente = 2
        while True:
            # priorité au slot déjà détenu (reprise après crash)
            deja = self.coll.find_one({"holder": self.moi, "_id": {"$regex": f"^n{self.n}-slot"}})
            ordre = ([int(deja["_id"].split("slot")[1])] if deja else []) + list(range(self.n))
            for k in ordre:
                if self._tenter(k):
                    self.slot = k
                    threading.Thread(target=self._renouveler, daemon=True).start()
                    return k
            log.info("Aucun slot libre parmi %d : instance en attente (standby)", self.n)
            time.sleep(attente)
            attente = min(attente * 2, BAIL_TTL_S)

    def _renouveler(self) -> None:
        while not self.perdu.is_set():
            time.sleep(BAIL_TTL_S / 3)
            try:
                if not self._tenter(self.slot):
                    log.error("Bail du slot %s perdu au profit d'une autre instance", self.slot)
                    self.perdu.set()
            except PyMongoError as exc:   # MongoDB injoignable : on réessaie au prochain tour
                log.warning("Renouvellement du bail impossible : %s", exc)


def partitions_du_slot(slot: int, nb_instances: int, nb_partitions: int) -> list[int]:
    return [p for p in range(nb_partitions) if p % nb_instances == slot]


# ======================================================================== main
def lire_kafka(spark: SparkSession, partitions: Iterable[int]) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("assign", json.dumps({KAFKA_TOPIC: list(partitions)}))
            .option("startingOffsets", STARTING_OFFSETS)
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
            .option("kafka.reconnect.backoff.ms", "1000")
            .option("kafka.reconnect.backoff.max.ms", "30000")
            .option("kafka.request.timeout.ms", "30000")
            .load())


def demarrer_requetes(spark, source_factory, sink: MongoSink, ckpt_base: str):
    q_brut = (parser(source_factory()).writeStream
              .queryName("brut")
              .foreachBatch(sink.ecrire_brut)
              .option("checkpointLocation", f"{ckpt_base}/brut")
              .trigger(processingTime=TRIGGER_INTERVAL)
              .start())
    q_agg = (agregats(parser(source_factory())).writeStream
             .queryName("agregats")
             .outputMode("update")          # seules les fenêtres modifiées sont réécrites (upsert)
             .foreachBatch(sink.ecrire_agregats)
             .option("checkpointLocation", f"{ckpt_base}/agregats")
             .trigger(processingTime=TRIGGER_INTERVAL)
             .start())
    return [q_brut, q_agg]


def connecter_mongo() -> MongoClient:
    delai = 1
    while True:
        try:
            client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000, retryWrites=True, tz_aware=True)
            client.admin.command("ping")
            return client
        except PyMongoError as exc:
            log.warning("MongoDB injoignable (%s), nouvelle tentative dans %ds", exc, delai)
            time.sleep(delai)
            delai = min(delai * 2, 30)


def main() -> None:
    client = connecter_mongo()
    db = client.get_default_database()
    assurer_index(db)

    bail = Bail(db, SPARK_INSTANCES)
    slot = bail.acquerir()
    parts = partitions_du_slot(slot, SPARK_INSTANCES, KAFKA_PARTITIONS)
    ckpt = f"{CHECKPOINT_DIR}/n{SPARK_INSTANCES}-slot{slot}"
    log.info("Instance %s : slot %d/%d, partitions %s, checkpoint %s", bail.moi, slot, SPARK_INSTANCES, parts, ckpt)

    spark = (SparkSession.builder.appName(f"iot-streaming-slot{slot}")
             .config("spark.sql.shuffle.partitions", str(KAFKA_PARTITIONS))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.metricsEnabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sink = MongoSink(db, parts)

    delai = 5
    while True:
        requetes = demarrer_requetes(spark, lambda: lire_kafka(spark, parts), sink, ckpt)
        try:
            while not bail.perdu.is_set():
                if spark.streams.awaitAnyTermination(timeout=5):
                    break
            if bail.perdu.is_set():
                log.error("Arrêt : bail perdu (évite deux instances sur les mêmes partitions)")
                for q in requetes:
                    q.stop()
                sys.exit(1)
            # une requête s'est arrêtée sans exception : on relance
        except Exception as exc:  # noqa: BLE001 — StreamingQueryException, Kafka/Mongo indisponibles...
            log.error("Requête en échec : %s — redémarrage depuis le checkpoint dans %ds", exc, delai)
        for q in requetes:
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass
        spark.streams.resetTerminated()
        time.sleep(delai)
        delai = min(delai * 2, 60)


if __name__ == "__main__":
    main()
