import os
from typing import Optional
from fastapi import FastAPI, Query
from pymongo import MongoClient

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")

app = FastAPI(title="IoT Supervision API", version="1.0.0")
client = MongoClient(MONGO_URL)
db = client.get_default_database()


@app.get("/api/capteurs")
def lister_capteurs():
    pipeline = [
        {"$sort": {"event_time": -1}},
        {
            "$group": {
                "_id": {"capteur_id": "$capteur_id", "type": "$type"},
                "derniere_valeur": {"$first": "$valeur"},
                "dernier_event_time": {"$first": "$event_time"},
            }
        },
        {"$sort": {"_id.capteur_id": 1, "_id.type": 1}},
    ]
    resultats = list(db.mesures_brutes.aggregate(pipeline))
    capteurs = {}
    for r in resultats:
        cid = r["_id"]["capteur_id"]
        t = r["_id"]["type"]
        capteurs.setdefault(cid, {"capteur_id": cid, "dernieres_mesures": {}})
        capteurs[cid]["dernieres_mesures"][t] = {
            "valeur": r["derniere_valeur"],
            "event_time": r["dernier_event_time"],
        }
    return list(capteurs.values())


@app.get("/api/capteurs/{capteur_id}/agregats")
def lister_agregats(
    capteur_id: str,
    type: Optional[str] = None,
    limit: int = Query(50, ge=1, le=500),
    skip: int = Query(0, ge=0),
):
    filtre = {"capteur_id": capteur_id}
    if type:
        filtre["type"] = type

    curseur = (
        db.agregats.find(filtre, {"_id": 0})
        .sort("fenetre_debut", -1)
        .skip(skip)
        .limit(limit)
    )
    return list(curseur)


@app.get("/api/alertes")
def lister_alertes(statut: Optional[str] = None, limit: int = Query(50, ge=1, le=500)):
    filtre = {}
    if statut:
        filtre["statut"] = statut

    curseur = db.alertes.find(filtre, {"_id": 0}).sort("date_creation", -1).limit(limit)
    return list(curseur)


@app.get("/api/consolidations")
def lister_consolidations(date: Optional[str] = None, limit: int = Query(100, ge=1, le=1000)):
    filtre = {}
    if date:
        filtre["date"] = date

    curseur = db.consolidations_quotidiennes.find(filtre, {"_id": 0}).sort("date", -1).limit(limit)
    return list(curseur)