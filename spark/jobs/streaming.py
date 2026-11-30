import json
import os
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, avg, min, max, stddev, count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
HOSTNAME = os.getenv("HOSTNAME", "default")

# Initialisation des index MongoDB au demarrage
client_init = MongoClient(MONGO_URL)
db_init = client_init.get_default_database()
db_init.agregats.create_index([("capteur_id", 1), ("type", 1), ("fenetre_debut", 1)], unique=True)
db_init.agregats.create_index([("capteur_id", 1), ("type", 1), ("fenetre_debut", -1)])
db_init.mesures_brutes.create_index([("capteur_id", 1), ("type", 1), ("event_time", 1)], unique=True)
client_init.close()

schema_mesure = StructType([
    StructField("capteur_id", StringType(), False),
    StructField("type", StringType(), False),
    StructField("valeur", DoubleType(), False),
    StructField("event_time", LongType(), False),
])


def traiter_messages_bruts(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    lignes = batch_df.collect()
    client = MongoClient(MONGO_URL)
    db = client.get_default_database()

    ops_brutes = []
    docs_dlq = []
    maintenant = datetime.now(timezone.utc)

    for row in lignes:
        raw_str = row["raw_value"]
        try:
            data = json.loads(raw_str)
            if not isinstance(data, dict):
                raise ValueError("Le JSON n'est pas un objet")
            for champ in ["capteur_id", "type", "valeur", "event_time"]:
                if champ not in data or data[champ] is None:
                    raise ValueError(f"Champ manquant : {champ}")
            if not isinstance(data["valeur"], (int, float)) or isinstance(data["valeur"], bool):
                raise ValueError("Valeur non numerique")
            if data["type"] not in ["temperature", "humidite", "vibration"]:
                raise ValueError(f"Type inconnu : {data['type']}")

            doc = {
                "capteur_id": str(data["capteur_id"]),
                "type": str(data["type"]),
                "valeur": float(data["valeur"]),
                "event_time": int(data["event_time"]),
                "timestamp": datetime.fromtimestamp(data["event_time"] / 1000.0, tz=timezone.utc),
            }
            ops_brutes.append(
                UpdateOne(
                    {"capteur_id": doc["capteur_id"], "type": doc["type"], "event_time": doc["event_time"]},
                    {"$set": doc},
                    upsert=True,
                )
            )
        except Exception as e:
            docs_dlq.append({
                "message_brut": raw_str,
                "raison": str(e),
                "horodatage": maintenant,
            })

    if ops_brutes:
        db.mesures_brutes.bulk_write(ops_brutes, ordered=False)
    if docs_dlq:
        db.dlq.insert_many(docs_dlq)
    client.close()


def traiter_agregats_et_alertes(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    lignes = batch_df.collect()
    client = MongoClient(MONGO_URL)
    db = client.get_default_database()

    for row in lignes:
        capteur_id = row["capteur_id"]
        type_m = row["type"]
        f_debut = row["window"]["start"]
        f_fin = row["window"]["end"]
        moyenne = float(row["moyenne"]) if row["moyenne"] is not None else 0.0
        minimum = float(row["minimum"]) if row["minimum"] is not None else 0.0
        maximum = float(row["maximum"]) if row["maximum"] is not None else 0.0
        ecart_type = float(row["ecart_type"]) if row["ecart_type"] is not None else 0.0
        nb_mesures = int(row["nb_mesures"])

        # 1. Upsert idempotent dans agregats
        db.agregats.update_one(
            {"capteur_id": capteur_id, "type": type_m, "fenetre_debut": f_debut},
            {
                "$set": {
                    "capteur_id": capteur_id,
                    "type": type_m,
                    "fenetre_debut": f_debut,
                    "fenetre_fin": f_fin,
                    "moyenne": round(moyenne, 4),
                    "minimum": minimum,
                    "maximum": maximum,
                    "ecart_type": round(ecart_type, 4),
                    "nb_mesures": nb_mesures,
                }
            },
            upsert=True,
        )

        # 2. Detection d'anomalies sur la fenetre precedente complete
        fenetre_prec = db.agregats.find_one(
            {"capteur_id": capteur_id, "type": type_m, "fenetre_debut": {"$lt": f_debut}},
            sort=[("fenetre_debut", -1)],
        )

        if fenetre_prec and fenetre_prec.get("nb_mesures", 0) >= 5:
            ref_moy = fenetre_prec["moyenne"]
            ref_std = fenetre_prec["ecart_type"]

            if ref_std > 0:
                seuil = 2 * ref_std
                anomalie_detectee = (abs(maximum - ref_moy) > seuil) or (abs(minimum - ref_moy) > seuil)

                if anomalie_detectee:
                    valeur_fautive = maximum if abs(maximum - ref_moy) > abs(minimum - ref_moy) else minimum
                    alerte_existante = db.alertes.find_one(
                        {"capteur_id": capteur_id, "type": type_m, "statut": "active"}
                    )
                    if not alerte_existante:
                        db.alertes.insert_one({
                            "capteur_id": capteur_id,
                            "type": type_m,
                            "statut": "active",
                            "valeur_detectee": valeur_fautive,
                            "moyenne_ref": ref_moy,
                            "ecart_type_ref": ref_std,
                            "date_creation": datetime.now(timezone.utc),
                            "fenetre_debut": f_debut,
                        })
                else:
                    # Passage a resolue si une fenetre complete n'a plus de valeur hors seuil
                    db.alertes.update_many(
                        {"capteur_id": capteur_id, "type": type_m, "statut": "active"},
                        {"$set": {"statut": "resolue", "date_resolution": datetime.now(timezone.utc)}},
                    )

    client.close()


def main():
    spark = (
        SparkSession.builder.appName("IoTStreamingPlatform")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "iot.mesures")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    df_raw = df_kafka.selectExpr("CAST(value AS STRING) as raw_value")

    # Flux 1 : sauvegarde des mesures brutes + routage vers DLQ
    query_raw = (
        df_raw.writeStream.foreachBatch(traiter_messages_bruts)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/raw_{HOSTNAME}")
        .start()
    )

    # Flux 2 : parsing + fenetrage glissant + agregats + alertes
    parsed = (
        df_raw.select(from_json(col("raw_value"), schema_mesure).alias("data"))
        .select("data.*")
        .filter(
            col("capteur_id").isNotNull()
            & col("type").isin("temperature", "humidite", "vibration")
            & col("valeur").isNotNull()
            & col("event_time").isNotNull()
        )
        .withColumn("event_time", (col("event_time") / 1000).cast("timestamp"))
    )

    agregats = (
        parsed.withWatermark("event_time", "1 minute")
        .groupBy(
            col("capteur_id"),
            col("type"),
            window(col("event_time"), "30 seconds", "10 seconds"),
        )
        .agg(
            avg("valeur").alias("moyenne"),
            min("valeur").alias("minimum"),
            max("valeur").alias("maximum"),
            stddev("valeur").alias("ecart_type"),
            count("*").alias("nb_mesures"),
        )
    )

    query_agg = (
        agregats.writeStream.outputMode("update")
        .foreachBatch(traiter_agregats_et_alertes)
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/agg_{HOSTNAME}")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()