import json
import os
import random
import time
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "service-kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iot.mesures")

TYPES_MESURES = ["temperature", "humidite", "vibration"]


def creer_producteur():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                retries=5,
                acks="all",
            )
            print("Connecte a Kafka avec succes.")
            return producer
        except NoBrokersAvailable:
            print("Kafka non disponible, nouvelle tentative dans 3s...")
            time.sleep(3)


def generer_valeur(type_mesure, forcer_anomalie=False):
    if type_mesure == "temperature":
        return round(random.uniform(75.0, 95.0), 2) if forcer_anomalie else round(random.uniform(19.0, 23.0), 2)
    elif type_mesure == "humidite":
        return round(random.uniform(95.0, 99.0), 2) if forcer_anomalie else round(random.uniform(45.0, 55.0), 2)
    elif type_mesure == "vibration":
        return round(random.uniform(15.0, 25.0), 2) if forcer_anomalie else round(random.uniform(1.0, 3.0), 2)


def main():
    producer = creer_producteur()
    dernier_pic = time.time()

    while True:
        maintenant = time.time()
        injecter_anomalie = (maintenant - dernier_pic) >= 45
        if injecter_anomalie:
            dernier_pic = maintenant

        for i in range(1, 11):
            capteur_id = f"capteur-{i}"
            for type_mesure in TYPES_MESURES:
                # Injecte une anomalie sur capteur-1 (temperature) toutes les 45s
                est_anomalie = injecter_anomalie and i == 1 and type_mesure == "temperature"
                mesure = {
                    "capteur_id": capteur_id,
                    "type": type_mesure,
                    "valeur": generer_valeur(type_mesure, forcer_anomalie=est_anomalie),
                    "event_time": time.time_ns() // 1_000_000,
                }
                producer.send(
                    KAFKA_TOPIC,
                    value=json.dumps(mesure).encode("utf-8"),
                    key=capteur_id.encode("utf-8"),
                )

        producer.flush()
        time.sleep(0.5)


if __name__ == "__main__":
    main()