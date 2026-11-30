# Архитектура CDC → SCD Type 2 → Lakehouse

```mermaid
flowchart LR
  PG[PostgreSQL accounts] -->|WAL / logical decoding| DBZ[Debezium connector]
  DBZ -->|snapshot + CDC events| K[Kafka topic]
  K -->|key account_id| C[Python micro-batch consumer]
  C -->|SQL writes| T[Trino]
  C -->|invalid / stale| D[Kafka DLQ]
  C -.->|commit offsets after sink writes| K
  T -->|append raw envelope| B[Bronze Iceberg]
  T -->|close old + insert new| S[Silver SCD Type 2]
  S -->|current and not deleted| G[Gold current view]
  G --> BI[Analysts / BI]
  T <-->|Iceberg REST metadata| L[Lakekeeper]
  L -->|catalog metadata| MDB[PostgreSQL metadata DB]
  L -->|STS credentials| O[Silo S3 storage]
  T <-->|Parquet + Iceberg files| O
```

Цветовая логика draw.io: синий — источник/потребители; жёлтый — CDC и обработка; оранжевый — Kafka/S3; зелёный — Iceberg-слои; фиолетовый — каталог и SQL engine; красный — DLQ.
