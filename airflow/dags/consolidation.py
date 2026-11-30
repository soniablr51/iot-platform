import os
import statistics
from datetime import datetime, timedelta, timezone
import pandas as pd
from pymongo import MongoClient
from airflow import DAG
from airflow.operators.python import PythonOperator

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
DATA_LAKE_DIR = "/opt/airflow/data-lake"
ALERT_LOG_PATH = "/opt/airflow/logs/alertes_airflow.log"


def alerte_echec_callback(context):
    os.makedirs(os.path.dirname(ALERT_LOG_PATH), exist_ok=True)
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "inconnu"
    task_id = ti.task_id if ti else "inconnu"
    exec_date = context.get("ds", "date_inconnue")
    exception = context.get("exception", "Erreur non specifiee")

    message = f"[{datetime.now(timezone.utc).isoformat()}] ECHEC DEFINITIF - DAG: {dag_id} | Tache: {task_id} | Date logique: {exec_date} | Erreur: {exception}\n"
    with open(ALERT_LOG_PATH, "a", encoding="utf-8") as f:
        f.write(message)


def get_bornes_journee(logical_date):
    debut = datetime(logical_date.year, logical_date.month, logical_date.day, 0, 0, 0, tzinfo=timezone.utc)
    fin = debut + timedelta(days=1)
    return debut, fin


def task_extract(**context):
    logical_date = context["logical_date"]
    debut, fin = get_bornes_journee(logical_date)

    client = MongoClient(MONGO_URL)
    db = client.get_default_database()
    nb_mesures = db.mesures_brutes.count_documents({"timestamp": {"$gte": debut, "$lt": fin}})
    client.close()

    if nb_mesures == 0:
        raise ValueError(f"Aucune mesure trouvee pour la journee du {debut.strftime('%Y-%m-%d')}.")

    return nb_mesures


def task_quality_check(**context):
    logical_date = context["logical_date"]
    debut, fin = get_bornes_journee(logical_date)

    client = MongoClient(MONGO_URL)
    db = client.get_default_database()

    mesures = list(db.mesures_brutes.find({"timestamp": {"$gte": debut, "$lt": fin}}))
    nb_valides = len(mesures)
    nb_dlq = db.dlq.count_documents({"horodatage": {"$gte": debut, "$lt": fin}})
    client.close()

    if nb_valides < 1000:
        raise ValueError(f"Volume insuffisant : {nb_valides} mesures (< 1000 attendues).")

    total = nb_valides + nb_dlq
    taux_dlq = (nb_dlq / total) * 100 if total > 0 else 0
    if taux_dlq >= 2.0:
        raise ValueError(f"Taux DLQ trop eleve : {taux_dlq:.2f}% (>= 2%).")

    for m in mesures:
        t = m.get("type")
        v = m.get("valeur")
        if t == "temperature" and not (-50 <= v <= 150):
            raise ValueError(f"Temperature hors bornes physiques : {v}")
        if t == "humidite" and not (0 <= v <= 100):
            raise ValueError(f"Humidite hors bornes physiques : {v}")
        if t == "vibration" and not (0 <= v <= 100):
            raise ValueError(f"Vibration hors bornes physiques : {v}")


def task_consolidate(**context):
    logical_date = context["logical_date"]
    debut, fin = get_bornes_journee(logical_date)
    date_str = debut.strftime("%Y-%m-%d")

    client = MongoClient(MONGO_URL)
    db = client.get_default_database()

    mesures = list(db.mesures_brutes.find({"timestamp": {"$gte": debut, "$lt": fin}}))
    groupes = {}
    for m in mesures:
        cle = (m["capteur_id"], m["type"])
        groupes.setdefault(cle, []).append(m["valeur"])

    for (capteur_id, type_m), valeurs in groupes.items():
        nb_alertes = db.alertes.count_documents({
            "capteur_id": capteur_id,
            "type": type_m,
            "date_creation": {"$gte": debut, "$lt": fin},
        })

        moy = statistics.mean(valeurs)
        ecart = statistics.stdev(valeurs) if len(valeurs) > 1 else 0.0

        doc = {
            "date": date_str,
            "capteur_id": capteur_id,
            "type": type_m,
            "moyenne": round(moy, 4),
            "minimum": min(valeurs),
            "maximum": max(valeurs),
            "ecart_type": round(ecart, 4),
            "nb_mesures": len(valeurs),
            "nb_alertes": nb_alertes,
        }

        db.consolidations_quotidiennes.update_one(
            {"date": date_str, "capteur_id": capteur_id, "type": type_m},
            {"$set": doc},
            upsert=True,
        )

    client.close()


def task_export_parquet(**context):
    logical_date = context["logical_date"]
    debut, _ = get_bornes_journee(logical_date)
    date_str = debut.strftime("%Y-%m-%d")

    client = MongoClient(MONGO_URL)
    db = client.get_default_database()
    docs = list(db.consolidations_quotidiennes.find({"date": date_str}, {"_id": 0}))
    client.close()

    if not docs:
        raise ValueError(f"Aucune consolidation a exporter pour le {date_str}.")

    dossier_partition = os.path.join(DATA_LAKE_DIR, f"date={date_str}")
    os.makedirs(dossier_partition, exist_ok=True)
    chemin_fichier = os.path.join(dossier_partition, "consolidation.parquet")

    df = pd.DataFrame(docs)
    df.to_parquet(chemin_fichier, index=False)


default_args = {
    "owner": "hetic",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "on_failure_callback": alerte_echec_callback,
}

with DAG(
    dag_id="iot_consolidation_quotidienne",
    default_args=default_args,
    description="Consolidation quotidienne des mesures IoT",
    schedule="0 2 * * *",
    start_date=datetime(2026, 11, 25, tzinfo=timezone.utc),
    catchup=False,
    tags=["iot", "batch"],
) as dag:

    extract = PythonOperator(task_id="extract", python_callable=task_extract)
    quality_check = PythonOperator(task_id="quality_check", python_callable=task_quality_check)
    consolidate = PythonOperator(task_id="consolidate", python_callable=task_consolidate)
    export_parquet = PythonOperator(task_id="export_parquet", python_callable=task_export_parquet)

    extract >> quality_check >> consolidate >> export_parquet