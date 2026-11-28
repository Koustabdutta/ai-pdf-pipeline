import io
import json
import uuid
from datetime import datetime, timezone

import boto3
import ray
import requests
from botocore.config import Config
from confluent_kafka import Consumer
from pypdf import PdfReader
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

# Configuration
S3_ENDPOINT = "http://localhost:9000"
KAFKA_BROKER = "localhost:19092"
KAFKA_TOPIC = "pdf-events"
KAFKA_DLQ_TOPIC = "pdf-events-dlq"
KAFKA_GROUP = "ray-pdf-workers"
OLLAMA_URL = "http://localhost:11434/api/embeddings"
EMBED_MODEL = "nomic-embed-text"
QDRANT_URL = "http://localhost:6333"
QDRANT_COLLECTION = "pdf_chunks"
VECTOR_SIZE = 768


def ensure_qdrant_collection():
    client = QdrantClient(url=QDRANT_URL)
    collections = [c.name for c in client.get_collections().collections]
    if QDRANT_COLLECTION not in collections:
        client.create_collection(
            collection_name=QDRANT_COLLECTION,
            vectors_config=VectorParams(size=VECTOR_SIZE, distance=Distance.COSINE),
        )
        print(f"[Qdrant] Created collection: {QDRANT_COLLECTION}")


def send_to_dlq(event: dict, error_msg: str):
    from confluent_kafka import Producer
    dlq_producer = Producer({"bootstrap.servers": KAFKA_BROKER})
    dlq_payload = {
        "original_event": event,
        "error": error_msg,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    dlq_producer.produce(
        KAFKA_DLQ_TOPIC,
        key=event.get("file_hash", "unknown"),
        value=json.dumps(dlq_payload).encode("utf-8"),
    )
    dlq_producer.flush()


def chunk_text(text: str, chunk_size: int = 500, overlap: int = 100) -> list[str]:
    text = " ".join(text.split())
    if not text:
        return []
    chunks = []
    start = 0
    while start < len(text):
        end = start + chunk_size
        chunks.append(text[start:end])
        start += chunk_size - overlap
    return chunks


@ray.remote
def process_pdf_event(event: dict) -> str:
    filename = event["filename"]
    file_hash = event["file_hash"]
    s3_bucket = event["s3_bucket"]
    s3_key = event["s3_key"]

    print(f"[Ray Worker] Starting: {filename}")

    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            aws_access_key_id="any",
            aws_secret_access_key="any",
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        pdf_bytes = io.BytesIO()
        s3.download_fileobj(s3_bucket, s3_key, pdf_bytes)
        pdf_bytes.seek(0)

        reader = PdfReader(pdf_bytes)
        points = []
        chunk_counter = 0

        for page_num, page in enumerate(reader.pages, start=1):
            raw_text = page.extract_text() or ""
            for chunk in chunk_text(raw_text):
                resp = requests.post(
                    OLLAMA_URL,
                    json={"model": EMBED_MODEL, "prompt": chunk},
                    timeout=60,
                )
                resp.raise_for_status()
                vector = resp.json()["embedding"]

                point_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{file_hash}_{chunk_counter}"))
                points.append(
                    PointStruct(
                        id=point_id,
                        vector=vector,
                        payload={
                            "filename": filename,
                            "file_hash": file_hash,
                            "s3_key": s3_key,
                            "page": page_num,
                            "chunk_index": chunk_counter,
                            "text": chunk,
                        },
                    )
                )
                chunk_counter += 1

        if not points:
            raise ValueError("No extractable text found in PDF.")

        qdrant = QdrantClient(url=QDRANT_URL)
        qdrant.upsert(collection_name=QDRANT_COLLECTION, points=points)
        return f"[Ray Worker] Indexed {len(points)} chunks from '{filename}' into Qdrant."

    except Exception as e:
        send_to_dlq(event, str(e))
        return f"[DLQ] Routed '{filename}' to '{KAFKA_DLQ_TOPIC}' — Reason: {e}"


def main():
    ray.init(ignore_reinit_error=True)
    ensure_qdrant_collection()

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": KAFKA_GROUP,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    print(f"[Consumer] Listening to '{KAFKA_TOPIC}' (DLQ: '{KAFKA_DLQ_TOPIC}')...")

    pending_refs = []

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                event = json.loads(msg.value().decode("utf-8"))
                print(f"[Consumer] Received event for: {event['filename']}")
                pending_refs.append(process_pdf_event.remote(event))

            if pending_refs:
                done, pending_refs = ray.wait(pending_refs, num_returns=len(pending_refs), timeout=0.1)
                for ref in done:
                    print(ray.get(ref))
    except KeyboardInterrupt:
        print("\n[Consumer] Shutting down...")
    finally:
        consumer.close()
        ray.shutdown()


if __name__ == "__main__":
    main()
