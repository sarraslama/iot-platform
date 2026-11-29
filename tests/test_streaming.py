"""
Tests du job Spark sans Kafka ni MongoDB réels : la source Kafka est remplacée par
une source fichier (mêmes colonnes value/partition/offset/timestamp) et MongoDB par
mongomock. Lancement : pytest tests/test_streaming.py  (pyspark 3.4 + Java 11/17)
"""
from __future__ import annotations

import json
import math
import os
import random
import sys
import time
from pathlib import Path

import mongomock
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark" / "jobs"))
os.environ.setdefault("TRIGGER_INTERVAL", "1 second")
import streaming as job  # noqa: E402

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

ENV_SCHEMA = "p INT, o LONG, v STRING"


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


class FauxKafka:
    """Écrit des « messages » dans des fichiers lus en streaming."""

    def __init__(self, dossier: Path):
        self.dossier = dossier
        self.dossier.mkdir(parents=True, exist_ok=True)
        self.offset = 0
        self.n = 0

    def publier(self, messages: list[str], partition: int = 0) -> list[int]:
        offsets, lignes = [], []
        for m in messages:
            lignes.append(json.dumps({"p": partition, "o": self.offset, "v": m}))
            offsets.append(self.offset)
            self.offset += 1
        self.n += 1
        tmp = self.dossier / f".lot{self.n}.tmp"
        tmp.write_text("\n".join(lignes) + "\n")
        tmp.rename(self.dossier / f"lot{self.n:04d}.json")
        return offsets

    def source(self, spark):
        def factory():
            return (spark.readStream.schema(ENV_SCHEMA).json(str(self.dossier))
                    .select(F.col("v").alias("value"), F.col("p").alias("partition"),
                            F.col("o").alias("offset"), F.current_timestamp().alias("timestamp")))
        return factory


def msg(c, t, v, et, **extra):
    return json.dumps({"capteur_id": c, "type": t, "valeur": v, "event_time": et, **extra})


def attendre(requetes):
    for q in requetes:
        q.processAllAvailable()


def test_parsing_et_dlq(spark):
    rows = [(m, 0, i, None) for i, m in enumerate([
        msg("capteur-1", "temperature", 21.5, 1_700_000_000_000),
        '{"capteur_id": "capteur-1", "type": "temperature"',
        "pas du json",
        json.dumps(["capteur-1", 1]),
        json.dumps({"type": "humidite", "valeur": 1, "event_time": 1_700_000_000_000}),
        json.dumps({"capteur_id": "c", "type": "humidite", "event_time": 1_700_000_000_000}),
        json.dumps({"capteur_id": "c", "type": "humidite", "valeur": 3}),
        msg("c", "vibration", "abc", 1_700_000_000_000),
        msg("c", "vibration", "NaN", 1_700_000_000_000),
        msg("c", "pression", 1013, 1_700_000_000_000),
        msg("c", "temperature", 20, "hier"),
        msg("c", "temperature", 20, 9_999_999_999_999),
        "",
    ])]
    df = spark.createDataFrame(rows, "value STRING, partition INT, offset LONG, timestamp TIMESTAMP")
    raisons = [r.raison for r in job.parser(df).orderBy("offset").collect()]
    assert raisons == [None, "json_invalide", "json_invalide", "json_non_objet",
                       "champ_manquant:capteur_id", "champ_manquant:valeur", "champ_manquant:event_time",
                       "valeur_non_numerique", "valeur_non_numerique", "type_inconnu",
                       "event_time_invalide", "event_time_futur", "message_vide"]


def test_pipeline_complet(spark, tmp_path):
    db = mongomock.MongoClient(tz_aware=True).iot
    job.assurer_index(db)
    kafka = FauxKafka(tmp_path / "in")
    sink = job.MongoSink(db, partitions=[0])
    rng = random.Random(7)

    t0 = (int(time.time() * 1000) - 10 * 60_000) // 10_000 * 10_000   # aligné sur 10 s, il y a 10 min
    C, T = "capteur-1", "temperature"

    def serie(debut_s, fin_s, spike_a=None):
        out = []
        for k in range(debut_s * 2, fin_s * 2):          # une mesure / 500 ms
            et = t0 + k * 500
            v = 21 + 0.3 * math.sin(rng.uniform(0, 2 * math.pi))   # bruit borné, cf. producteur
            if spike_a is not None and et == t0 + spike_a * 1000:
                v = 30.0
            out.append(msg(C, T, round(v, 3), et))
        return out

    requetes = job.demarrer_requetes(spark, kafka.source(spark), sink, str(tmp_path / "ckpt"))
    try:
        # lot 1 : 0-60 s, pic à t=45 s, doublons, malformés
        lot1 = serie(0, 60, spike_a=45)
        kafka.publier(lot1 + lot1[:10] + ["{oops", msg(C, T, "abc", t0)])
        attendre(requetes)
        # lot 2 : 60-120 s => le watermark avance à ~ t0 + 60 s
        kafka.publier(serie(60, 120))
        attendre(requetes)
        # lot 3 : tardif intégré (event à t0+90 s, fenêtres encore ouvertes)
        #         + tardif écarté (event à t0+5 s : fenêtres <= t0+40 s fermées)
        tardif_ok = msg(C, T, 21.0, t0 + 90_000 + 250)
        tardif_ko = msg(C, T, 21.0, t0 + 5_000 + 250)
        kafka.publier([tardif_ok, tardif_ko] + serie(120, 150))
        attendre(requetes)
        kafka.publier(serie(150, 200))     # fait avancer l'horizon de détection
        attendre(requetes)
    finally:
        for q in requetes:
            q.stop()

    # --- mesures brutes : doublons neutralisés, tardifs (même écartés) conservés
    assert db.mesures.count_documents({}) == 400 + 2
    # --- DLQ
    assert sorted(d["raison"] for d in db.dlq.find()) == ["json_invalide", "valeur_non_numerique"]

    # --- agrégats : par (capteur, type), fenêtres de 30 s alignées sur 10 s, pas de doublon
    aggs = {a["fenetre_debut"].timestamp() * 1000 - t0: a for a in db.agregats.find({"capteur_id": C, "type": T})}
    assert all(a["fenetre_fin"].timestamp() * 1000 - a["fenetre_debut"].timestamp() * 1000 == 30_000
               for a in aggs.values())
    plein = aggs[30_000]                  # fenêtre [30 s, 60 s) : 60 mesures, doublons exclus
    assert plein["nb_mesures"] == 60
    # le tardif intégré (t0+90.25 s) a rejoint les fenêtres [70,100), [80,110), [90,120)
    assert aggs[90_000]["nb_mesures"] == 61
    # le tardif écarté (t0+5.25 s) n'a pas modifié la fenêtre [0,30) (déjà fermée)
    assert aggs[0]["nb_mesures"] == 60

    # --- alerte : le pic à t0+45 s, référence = fenêtre [10 s, 40 s)
    alertes = list(db.alertes.find())
    assert len(alertes) == 1, alertes
    a = alertes[0]
    assert a["event_time_ms"] == t0 + 45_000
    assert a["reference"]["fenetre_debut"].timestamp() * 1000 == t0 + 10_000
    assert a["reference"]["nb_mesures"] >= job.MIN_OBS_REFERENCE
    # résolue : une fenêtre complète [50 s, 80 s) sans valeur hors seuil a été contrôlée
    assert a["statut"] == "resolue"


def test_rejeu_idempotent(spark, tmp_path):
    """Rejouer exactement les mêmes messages (nouveau checkpoint) ne crée aucun doublon."""
    db = mongomock.MongoClient(tz_aware=True).iot
    job.assurer_index(db)
    t0 = (int(time.time() * 1000) - 5 * 60_000) // 10_000 * 10_000
    messages = [msg("capteur-2", "humidite", 45 + (k % 5) * 0.1, t0 + k * 500) for k in range(120)]
    etats = []
    for essai in range(2):
        kafka = FauxKafka(tmp_path / f"in{essai}")
        sink = job.MongoSink(db, partitions=[0])
        reqs = job.demarrer_requetes(spark, kafka.source(spark), sink, str(tmp_path / f"ckpt{essai}"))
        try:
            kafka.publier(messages)
            attendre(reqs)
        finally:
            for q in reqs:
                q.stop()
        etats.append(sorted((a["fenetre_debut"], a["nb_mesures"], round(a["moyenne"], 9))
                            for a in db.agregats.find({}, {"_id": 0})))
    assert etats[0] == etats[1]
    assert db.mesures.count_documents({}) == 120


def test_partitions_du_slot():
    assert job.partitions_du_slot(0, 1, 6) == [0, 1, 2, 3, 4, 5]
    assert job.partitions_du_slot(0, 2, 6) == [0, 2, 4]
    assert job.partitions_du_slot(1, 2, 6) == [1, 3, 5]


def test_bail_slots():
    db = mongomock.MongoClient(tz_aware=True).iot
    b1, b2, b3 = job.Bail(db, 2), job.Bail(db, 2), job.Bail(db, 2)
    b1.moi, b2.moi, b3.moi = "a", "b", "c"
    assert b1._tenter(0) and not b2._tenter(0) and b2._tenter(1)
    assert not b3._tenter(0) and not b3._tenter(1)       # standby
    assert b1._tenter(0)                                  # renouvellement par le détenteur
