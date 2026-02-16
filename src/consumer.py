import json
import mysql.connector
from confluent_kafka import Consumer, KafkaError

from src.scoring import score_event

BOOTSTRAP = "localhost:9092"
TOPIC = "transactions"
GROUP = "tx-consumers-db"   

INSERT_SQL = """
INSERT IGNORE INTO transaction_scores
(trans_num, trans_date_trans_time, amt, merchant, category, state, score, pred)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
"""

BATCH_SIZE = 500  

def main():
    # Kafka (commit offsets only after DB commit)
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",

        "enable.auto.commit": False,
        "session.timeout.ms": 60000,
        "heartbeat.interval.ms": 3000,
        "max.poll.interval.ms": 600000,
    })

    # MySQL
    db = mysql.connector.connect(
        host="127.0.0.1",
        user="app",
        password="app123",
        database="fraud_db"
    )
    cursor = db.cursor()

    c.subscribe([TOPIC])
    print(f"Listening on '{TOPIC}'...")

    batch = []
    last_msg = None
    count = 0

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print("Kafka error:", msg.error())
                continue

            event = json.loads(msg.value().decode("utf-8"))
            score, pred = score_event(event)

            batch.append((
                event.get("trans_num"),
                event.get("trans_date_trans_time"),
                float(event.get("amt", 0) or 0.0),
                event.get("merchant"),
                event.get("category"),
                event.get("state"),
                float(score),
                int(pred),
            ))
            last_msg = msg
            count += 1

            if len(batch) >= BATCH_SIZE:
                cursor.executemany(INSERT_SQL, batch)
                db.commit()

                # commit Kafka offset AFTER DB commit succeeded
                c.commit(message=last_msg, asynchronous=False)

                if count % 5000 == 0:
                    print(f"Inserted {count:,} rows | last_score={score:.6e} pred={pred}")

                batch.clear()

    except KeyboardInterrupt:
        print("Stopping...")

    finally:
        # flush remaining batch
        try:
            if batch:
                cursor.executemany(INSERT_SQL, batch)
                db.commit()
                if last_msg is not None:
                    c.commit(message=last_msg, asynchronous=False)
        except Exception as e:
            print("Final flush failed:", e)

        c.close()
        cursor.close()
        db.close()

if __name__ == "__main__":
    main()
