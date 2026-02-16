import json
import time
import pandas as pd
from confluent_kafka import Producer

BOOTSTRAP = "localhost:9092"
TOPIC = "transactions"

CSV_PATH = "D:\\fraud-streaming-pipeline\\data\\fraudTrain.csv"  

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")

def main():
    p = Producer({"bootstrap.servers": BOOTSTRAP})

    df = pd.read_csv(CSV_PATH).drop(columns=["Unnamed: 0"], errors="ignore")
    print(f"Loaded {len(df)} rows from {CSV_PATH}. Streaming to '{TOPIC}'...")

    start = time.time()

    for i, row in enumerate(df.itertuples(index=False), start=1):
        event = row._asdict()
        payload = json.dumps(event, default=str)
        key = str(event.get("trans_num", i))

        # produce is async; we must poll to serve delivery callbacks
        p.produce(TOPIC, key=key, value=payload, callback=delivery_report)
        p.poll(0)

        # progress log
        if i % 10000 == 0:
            elapsed = time.time() - start
            rate = i / elapsed if elapsed > 0 else 0
            print(f"Sent {i:,} messages | {rate:,.0f} msg/s")

        
        if i % 50000 == 0:
            p.flush()

        

    p.flush()
    print("Done streaming.")

if __name__ == "__main__":
    main()
