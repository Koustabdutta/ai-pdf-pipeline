import hashlib
import json
import os
import time
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from confluent_kafka import Producer
from watchdog.events import FileSystemEventHandler
from watchdog.observers.polling import PollingObserver

# Configuration
WATCH_DIR = "./incoming_pdfs"
S3_ENDPOINT = "http://localhost:9000"
S3_BUCKET = "raw-pdfs"
KAFKA_BROKER = "localhost:19092"
KAFKA_TOPIC = "pdf-events"

# 1. Initialize SeaweedFS (S3) Client with path-style addressing
s3_client = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id="any",
    aws_secret_access_key="any",
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)

# 2. Initialize Redpanda (Kafka) Producer
producer = Producer({"bootstrap.servers": KAFKA_BROKER})


def ensure_bucket_exists():
    try:
        s3_client.head_bucket(Bucket=S3_BUCKET)
    except ClientError:
        s3_client.create_bucket(Bucket=S3_BUCKET)
        print(f"[S3] Created bucket: {S3_BUCKET}")


def compute_sha256(filepath: str) -> str:
    sha256 = hashlib.sha256()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            sha256.update(chunk)
    return sha256.hexdigest()


def delivery_report(err, msg):
    if err is not None:
        print(f"[Kafka] Delivery failed: {err}")
    else:
        print(f"[Kafka] Event sent to {msg.topic()} [partition {msg.partition()}] @ offset {msg.offset()}")


def process_pdf(filepath: str):
    if not filepath.lower().endswith(".pdf") or not os.path.exists(filepath):
        return

    time.sleep(1)
    filename = os.path.basename(filepath)
    file_hash = compute_sha256(filepath)
    s3_key = f"{file_hash[:12]}_{filename}"

    print(f"\n[Watcher] Detected new PDF: {filename}")

    s3_client.upload_file(filepath, S3_BUCKET, s3_key)
    print(f"[S3] Uploaded to s3://{S3_BUCKET}/{s3_key}")

    payload = {
        "event_id": file_hash[:16],
        "file_hash": file_hash,
        "filename": filename,
        "s3_bucket": S3_BUCKET,
        "s3_key": s3_key,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }

    producer.produce(
        KAFKA_TOPIC,
        key=file_hash,
        value=json.dumps(payload).encode("utf-8"),
        callback=delivery_report,
    )
    producer.flush()


class PDFHandler(FileSystemEventHandler):
    def on_created(self, event):
        if not event.is_directory:
            process_pdf(event.src_path)

    def on_moved(self, event):
        if not event.is_directory:
            process_pdf(event.dest_path)


if __name__ == "__main__":
    ensure_bucket_exists()
    os.makedirs(WATCH_DIR, exist_ok=True)

    observer = PollingObserver()
    observer.schedule(PDFHandler(), path=WATCH_DIR, recursive=False)
    observer.start()
    print(f"[Watcher] Monitoring '{WATCH_DIR}' for new PDFs... (Press Ctrl+C to stop)")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()