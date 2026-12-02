"""
API REST de consultation (FastAPI) — port 3001.

  GET /api/capteurs                     capteurs connus + dernière mesure par type
  GET /api/capteurs/{id}/agregats       agrégats fenêtrés (filtres type, debut, fin ; pagination)
  GET /api/alertes                      alertes (filtre statut active|resolue), date décroissante
  GET /api/consolidations               consolidations quotidiennes du DAG Airflow
  GET /health                           sonde de vie (ping MongoDB)
Documentation interactive : http://localhost:3001/docs
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import PyMongoError

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/iot")
TYPES = ("temperature", "humidite", "vibration")
TAILLE_MAX = 500


class TypeMesure(str, Enum):
    temperature = "temperature"
    humidite = "humidite"
    vibration = "vibration"


class Statut(str, Enum):
    active = "active"
    resolue = "resolue"


_client: Optional[MongoClient] = None


def get_db():
    return _client.get_default_database()


def assurer_index(db) -> None:
    db.agregats.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("fenetre_debut", DESCENDING)],
                             name="api_capteur_type_fenetre_desc")
    db.mesures.create_index([("capteur_id", ASCENDING), ("type", ASCENDING), ("event_time", DESCENDING)],
                            name="capteur_type_time")
    db.alertes.create_index([("statut", ASCENDING), ("event_time", DESCENDING)], name="statut_time")
    db.consolidations_quotidiennes.create_index([("date", ASCENDING), ("capteur_id", ASCENDING), ("type", ASCENDING)],
                                                unique=True, name="uniq_date_capteur_type")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000, tz_aware=True, retryReads=True)
    try:
        assurer_index(_client.get_default_database())
    except PyMongoError:
        pass  # MongoDB pas encore prêt : les index seront créés par Spark / init-mongo.js
    yield


app = FastAPI(title="IoT Platform API", version="1.0.0", lifespan=lifespan,
              description="Consultation des agrégats, alertes et consolidations IoT")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"])


def serialiser(doc: dict) -> dict:
    out = {}
    for k, v in doc.items():
        if k == "_id":
            out["id"] = str(v)
        elif isinstance(v, datetime):
            out[k] = (v if v.tzinfo else v.replace(tzinfo=timezone.utc)).isoformat()
        elif isinstance(v, dict):
            out[k] = serialiser(v)
        else:
            out[k] = v
    return out


def page(coll, filtre: dict, tri: list, page_: int, taille: int, projection: Optional[dict] = None) -> dict:
    total = coll.count_documents(filtre)
    docs = coll.find(filtre, projection).sort(tri).skip((page_ - 1) * taille).limit(taille)
    return {"total": total, "page": page_, "taille": taille,
            "pages": (total + taille - 1) // taille, "items": [serialiser(d) for d in docs]}


@app.get("/health")
def health(db=Depends(get_db)):
    try:
        db.command("ping")
        return {"status": "ok", "mongo": "ok"}
    except PyMongoError as exc:
        raise HTTPException(status_code=503, detail=f"MongoDB indisponible : {exc}")


@app.get("/api/capteurs")
def capteurs(db=Depends(get_db)) -> dict[str, Any]:
    """Dernière mesure par (capteur, type). Le $sort sur l'index (capteur_id, type, event_time -1)
    suivi d'un $group/$first est exécuté par MongoDB en DISTINCT_SCAN : un saut d'index par couple,
    sans parcourir les millions de mesures."""
    pipeline = [
        {"$sort": {"capteur_id": 1, "type": 1, "event_time": -1}},
        {"$group": {"_id": {"capteur_id": "$capteur_id", "type": "$type"},
                    "valeur": {"$first": "$valeur"}, "event_time": {"$first": "$event_time"}}},
    ]
    par_capteur: dict[str, dict] = {}
    for d in db.mesures.aggregate(pipeline):
        c = par_capteur.setdefault(d["_id"]["capteur_id"], {"capteur_id": d["_id"]["capteur_id"], "derniere_mesure": {}})
        et = d["event_time"]
        c["derniere_mesure"][d["_id"]["type"]] = {
            "valeur": d["valeur"],
            "event_time": (et if et.tzinfo else et.replace(tzinfo=timezone.utc)).isoformat()}
    items = sorted(par_capteur.values(), key=lambda c: c["capteur_id"])
    return {"total": len(items), "items": items}


@app.get("/api/capteurs/{capteur_id}/agregats")
def agregats(capteur_id: str,
             type: Optional[TypeMesure] = Query(None, description="temperature | humidite | vibration"),
             debut: Optional[datetime] = Query(None, description="fenetre_debut >= (ISO 8601)"),
             fin: Optional[datetime] = Query(None, description="fenetre_debut < (ISO 8601)"),
             page_: int = Query(1, ge=1, alias="page"),
             taille: int = Query(100, ge=1, le=TAILLE_MAX),
             db=Depends(get_db)):
    """Exploite l'index {capteur_id: 1, type: 1, fenetre_debut: -1} : égalité sur les deux
    premiers champs, plage + tri sur le troisième. Sans filtre de type, on passe la liste
    des 3 types en $in : MongoDB fusionne 3 parcours d'index déjà triés (SORT_MERGE)."""
    filtre: dict[str, Any] = {"capteur_id": capteur_id,
                              "type": type.value if type else {"$in": list(TYPES)}}
    if debut or fin:
        filtre["fenetre_debut"] = {**({"$gte": debut} if debut else {}), **({"$lt": fin} if fin else {})}
    res = page(db.agregats, filtre, [("fenetre_debut", DESCENDING)], page_, taille)
    if res["total"] == 0 and not db.mesures.find_one({"capteur_id": capteur_id}, {"_id": 1}):
        raise HTTPException(status_code=404, detail=f"Capteur inconnu : {capteur_id}")
    return res


@app.get("/api/alertes")
def alertes(statut: Optional[Statut] = Query(None),
            capteur_id: Optional[str] = None,
            type: Optional[TypeMesure] = None,
            page_: int = Query(1, ge=1, alias="page"),
            taille: int = Query(100, ge=1, le=TAILLE_MAX),
            db=Depends(get_db)):
    filtre: dict[str, Any] = {}
    if statut:
        filtre["statut"] = statut.value
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    if type:
        filtre["type"] = type.value
    return page(db.alertes, filtre, [("event_time", DESCENDING)], page_, taille)


@app.get("/api/consolidations")
def consolidations(date: Optional[str] = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
                   capteur_id: Optional[str] = None,
                   type: Optional[TypeMesure] = None,
                   page_: int = Query(1, ge=1, alias="page"),
                   taille: int = Query(100, ge=1, le=TAILLE_MAX),
                   db=Depends(get_db)):
    filtre: dict[str, Any] = {}
    if date:
        filtre["date"] = date
    if capteur_id:
        filtre["capteur_id"] = capteur_id
    if type:
        filtre["type"] = type.value
    return page(db.consolidations_quotidiennes, filtre,
                [("date", DESCENDING), ("capteur_id", ASCENDING), ("type", ASCENDING)], page_, taille)
