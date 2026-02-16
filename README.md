# Fraud Streaming Pipeline (Kafka → LightGBM Scoring → MySQL)

A minimal end‑to‑end streaming demo:

1) **Producer** streams transaction events to **Kafka** (`transactions` topic)  
2) **Consumer** reads events, runs **LightGBM** fraud scoring (`src/scoring.py`)  
3) **Consumer** writes `(score, pred)` + key fields into **MySQL** (`transaction_scores` table)

---

## Repo Structure

```
fraud-streaming-pipeline/
├─ README
├─ src/
│  ├─ __init__.py
│  ├─ producer.py
│  ├─ consumer.py
│  └─ scoring.py
├─ pretrained_LightGBM/                  
│  ├─ lgbm_model.joblib
│  ├─ feature_columns.joblib
│  ├─ freq_maps.joblib
│  └─ metadata.json
├─ data/
│  └─ fraudTest.csv 
   └─ fraudTrain.csv          
├─ docker-compose.yml    
├─ notebooks
   ├─ model_training  
└─ docs/
   ├─ screenshots/
   │  ├─ producer_streaming.png
   │  ├─ consumer_inserting.png
   │  ├─ mysql_count.png
   │  ├─ pred_distribution.png
   │  ├─ fraud_predictions.png
   │  ├─ top_fraud_predictions_by_score.png
   │  ├─ kafka_sample_messages.png
   │  └─ schema.png
   └─ test-data/
      ├─ kafka_messages.txt
      └─ mysql_schema.txt
```

> **Important (Windows):** Run modules from the repo root using `python -m ...` (not `python src/consumer.py`),
> otherwise imports like `from src.scoring import score_event` can fail.

---

## Prerequisites

- Docker Desktop
- Python 3.10+ (tested on Windows)
- pip packages:
  ```bash
  pip install -r requirements.txt
  ```
  If you don’t have a requirements file, install at least:
  ```bash
  pip install confluent-kafka mysql-connector-python pandas numpy joblib scikit-learn lightgbm
  ```

---

## 1) Start Infrastructure (Kafka + MySQL)

From the repo root:

```bash
docker compose up -d
docker ps
```

Expected running containers include:
- `...zookeeper...`
- `...kafka...`
- `fraud-mysql`

---

## 2) Create MySQL Table (and uniqueness)

Create the table:

```bash
docker exec -it fraud-mysql mysql -uroot -proot -D fraud_db -e "CREATE TABLE IF NOT EXISTS transaction_scores (id BIGINT AUTO_INCREMENT PRIMARY KEY, trans_num VARCHAR(64), trans_date_trans_time VARCHAR(32), amt DOUBLE, merchant VARCHAR(255), category VARCHAR(128), state VARCHAR(16), score DOUBLE NOT NULL, pred TINYINT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);"
```

Add a unique key on `trans_num` (prevents duplicates if you re-run consumer/producer):

```bash
docker exec -it fraud-mysql mysql -uroot -proot -D fraud_db -e "ALTER TABLE transaction_scores ADD UNIQUE KEY uniq_trans_num (trans_num);"
```

---

## 3) Run the Producer (Kafka)

Producer streams rows from `data/fraudTest.csv` to Kafka:

```bash
python -m src.producer
```

You should see a counter like “Sent … messages … Done streaming.”

**Screenshot:** Producer streaming  
![](docs/screenshots/producer_streaming.png)

---

## 4) Run the Consumer (Score + Insert into MySQL)

Consumer reads Kafka events, runs `score_event(...)`, and inserts into MySQL.

```bash
python -m src.consumer
```

You should see progress like “Inserted 5,000 rows …”

**Screenshot:** Consumer inserting  
![](docs/screenshots/consumer_inserting.png)

### When does the consumer stop?
- The consumer is designed to run continuously and will **keep waiting** for new Kafka messages.
- Stop it manually with **Ctrl+C** after you confirm the pipeline works (or after you reach your desired row count).

---

## 5) Verification Queries (MySQL)

### A) Total inserted rows

```bash
docker exec -it fraud-mysql mysql -uapp -papp123 -D fraud_db -e "SELECT COUNT(*) AS cnt FROM transaction_scores;"
```

**Screenshot:** count increasing  
![](docs/screenshots/mysql_count.png)

### B) Fraud prediction distribution (pred=0 vs pred=1)

```bash
docker exec -it fraud-mysql mysql -uapp -papp123 -D fraud_db -e "SELECT pred, COUNT(*) AS n FROM transaction_scores GROUP BY pred;"
```

**Screenshot:** pred distribution  
![](docs/screenshots/pred_distribution.png)

### C) Show fraud predictions (pred=1 rows)

```bash
docker exec -it fraud-mysql mysql -uapp -papp123 -D fraud_db -e "SELECT trans_num, amt, score, pred, created_at FROM transaction_scores WHERE pred = 1 ORDER BY score DESC LIMIT 20;"
```

**Screenshot:** pred=1 sample  
![](docs/screenshots/fraud_predictions.png)

### D) Top high‑risk transactions by score (regardless of pred)

```bash
docker exec -it fraud-mysql mysql -uapp -papp123 -D fraud_db -e "SELECT trans_num, amt, score, pred FROM transaction_scores ORDER BY score DESC LIMIT 10;"
```

**Screenshot:** top scores  
![](docs/screenshots/top_fraud_predictions_by_score.png)

---

## 6) Sample Kafka Messages (Test Data)

To view a few raw Kafka events from the topic:

```bash
docker exec -it fraud-streaming-pipeline-kafka-1 kafka-console-consumer --bootstrap-server localhost:9092 --topic transactions --from-beginning --max-messages 5
```

**Screenshot:** sample Kafka messages  
![](docs/screenshots/kafka_sample_messages.png)

Also included as a file: `docs/test-data/kafka_messages.txt`

---

## 7) MySQL Schema (Test Data)

Print the table schema:

```bash
docker exec -it fraud-mysql mysql -uapp -papp123 -D fraud_db -e "SHOW CREATE TABLE transaction_scores\G"
```

**Screenshot:** schema output  
![](docs/screenshots/schema.png)

Also included as a file: `docs/test-data/mysql_schema.txt`

---


## Deliverables Checklist

- **Code Repository**: `src/` + `docker-compose.yml` + `pretrained_LightGBM/`
- **Documentation**: this `README.md`
- **Test Data**:
  - `docs/test-data/kafka_messages.txt`
  - `docs/test-data/mysql_schema.txt`
  - Screenshots under `docs/screenshots/`
