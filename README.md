# Plateforme de Supervision IoT en Temps Réel & Batch

Plateforme data engineering conteneurisée permettant l'ingestion temps réel de capteurs industriels (température, humidité, vibration), le calcul d'agrégats glissants et la détection d'anomalies via Apache Spark, le stockage idempotent dans MongoDB, l'orchestration batch quotidienne via Apache Airflow et l'exposition via une API REST FastAPI.

---

## 1. Architecture Cible et Flux de Données

```text
[service-producer : 10 capteurs x 3 grandeurs (500 ms)]
        │  (JSON, clé = capteur_id)
        ▼
[service-kafka : Topic iot.mesures (6 partitions, mode KRaft)]
        │
        ▼
[service-spark : Spark Structured Streaming] ──► Volume persistant (/checkpoints)
        │  (Fenêtres glissantes 30s / pas 10s, watermark 1 min)
        ├──► Mesures brutes, Agrégats (upsert), Alertes, DLQ ──► [service-db : MongoDB 7.0]
        │                                                               │
        │                                           ┌───────────────────┴───────────────────┐
        │                                           ▼                                       ▼
        │                                  [service-api : FastAPI]                 [service-airflow : DAG Batch]
        │                                  (http://localhost:3001)                 (http://localhost:8080)
        │                                                                                   │
        │                                                                                   ▼
        │                                                                        [Data Lake Local Parquet]
        │                                                                        (data-lake/date=YYYY-MM-DD)