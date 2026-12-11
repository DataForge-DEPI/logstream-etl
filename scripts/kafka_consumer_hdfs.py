import json
import os
import subprocess
from datetime import datetime, timezone
from kafka import KafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "server_logs_topic"
BATCH_SIZE = 50000
LOCAL_RAW_DIR = "data/raw"
HDFS_RAW_DIR = "/raw_logs"


def upload_to_hdfs(local_filepath, filename):
    container_tmp_path = f"/tmp/{filename}"
    subprocess.run(["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", HDFS_RAW_DIR], check=True)
    subprocess.run(["docker", "cp", local_filepath, f"namenode:{container_tmp_path}"], check=True)
    subprocess.run(["docker", "exec", "namenode", "hdfs", "dfs", "-put", "-f", container_tmp_path, f"{HDFS_RAW_DIR}/{filename}"], check=True)
    subprocess.run(["docker", "exec", "namenode", "rm", "-f", container_tmp_path], check=True)


def main():
    os.makedirs(LOCAL_RAW_DIR, exist_ok=True)
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id="hdfs_raw_consumer_group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=10000
    )

    batch = []
    batch_count = 0
    print(f"[+] Listening to {TOPIC} on {BOOTSTRAP}...")

    try:
        for message in consumer:
            batch.append(message.value)
            if len(batch) >= BATCH_SIZE:
                batch_count += 1
                ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
                filename = f"raw_logs_{ts}.jsonl"
                local_path = os.path.join(LOCAL_RAW_DIR, filename)
                with open(local_path, "w", encoding="utf-8") as f:
                    for record in batch:
                        f.write(json.dumps(record) + "\n")
                upload_to_hdfs(local_path, filename)
                consumer.commit()
                print(f"[✔] Batch {batch_count} ({len(batch)} records) saved to HDFS: {HDFS_RAW_DIR}/{filename}")
                batch = []

        if batch:
            batch_count += 1
            ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
            filename = f"raw_logs_{ts}.jsonl"
            local_path = os.path.join(LOCAL_RAW_DIR, filename)
            with open(local_path, "w", encoding="utf-8") as f:
                for record in batch:
                    f.write(json.dumps(record) + "\n")
            upload_to_hdfs(local_path, filename)
            consumer.commit()

            print(f"[✔] Final Batch {batch_count} ({len(batch)} records) saved to HDFS: {HDFS_RAW_DIR}/{filename}")

    finally:
        consumer.close()
        print("[+] Consumer closed.")


if __name__ == "__main__":
    main()
