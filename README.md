# Local Event-Driven AI PDF Pipeline

An end-to-end, 100% open-source data engineering and RAG pipeline that watches for incoming PDFs, archives raw files to S3-compatible storage, streams ingestion events through Kafka, processes and embeds chunks in parallel with Ray + GPU-accelerated Ollama, indexes vectors in Qdrant, and serves semantic search via Streamlit.

## Architecture

```mermaid
flowchart LR
    A[incoming_pdfs/] -->|Watchdog| B[producer.py]
    B -->|Raw PDF| C[(SeaweedFS S3)]
    B -->|JSON Event| D[Redpanda: pdf-events]
    D --> E[worker.py / Ray]
    C -->|Download PDF| E
    E -->|Chunk & Embed| F[Ollama GPU]
    E -->|Upsert Vectors| G[(Qdrant)]
    E -.->|On Error| H[Redpanda: pdf-events-dlq]
    G --> I[Streamlit RAG UI]
    F --> I
    C -.-> J[reconcile.py]
    G -.-> J
```

## Key Features
* **Real-Time File Ingestion:** Automatically detects newly added PDFs, computes SHA-256 hashes, archives raw files to S3-compatible object storage, and publishes metadata events.
* **Distributed GPU Processing:** Consumes Kafka events via Ray workers to extract text, chunk pages with overlap, and generate 768-dim embeddings locally on an NVIDIA GPU.
* **Idempotent Vector Indexing:** Uses deterministic UUIDv5 point IDs in Qdrant so re-ingesting the same document never creates duplicate vectors.
* **Dead Letter Queue (DLQ):** Automatically routes corrupted or unreadable PDFs to `pdf-events-dlq` with timestamps and error details.
* **Storage Reconciliation:** Includes an audit script (`src/reconcile.py`) that compares raw objects in SeaweedFS against indexed vectors in Qdrant to catch missed or failed files.
* **Local RAG Interface:** Streamlit web app for semantic search and grounded Q&A with source citations (filename, page number, similarity score).

## Tech Stack
* **Object Storage:** SeaweedFS (S3-compatible API)
* **Event Streaming & DLQ:** Redpanda + Redpanda Console (Kafka API)
* **Distributed Compute:** Ray
* **GPU Inference & Embeddings:** Ollama (`nomic-embed-text`, `qwen2.5:7b`)
* **Vector Database:** Qdrant
* **Search & RAG UI:** Streamlit
* **Language & Libraries:** Python, `watchdog`, `boto3`, `confluent-kafka`, `pypdf`, `qdrant-client`

## Project Structure
```text
ai-pdf-pipeline/
├── docker-compose.yml      # SeaweedFS, Redpanda, Console, Qdrant, Ollama
├── requirements.txt        # Python dependencies
├── incoming_pdfs/          # Drop zone for new PDFs
└── src/
    ├── producer.py         # Folder watcher, S3 uploader, Kafka producer
    ├── worker.py           # Kafka consumer, Ray workers, GPU embedder, DLQ router
    ├── app.py              # Streamlit semantic search & RAG UI
    └── reconcile.py        # SeaweedFS-to-Qdrant reconciliation audit
```

## Prerequisites
* Docker & Docker Compose (with NVIDIA Container Toolkit / WSL2 GPU passthrough)
* Python 3.10+
* NVIDIA GPU (tested on RTX 5070 12GB)

## Quick Start

### 1. Start Infrastructure
```bash
docker compose up -d
docker exec -it ollama ollama pull nomic-embed-text
docker exec -it ollama ollama pull qwen2.5:7b
```
Open Redpanda Console (`http://localhost:8080`) and create two topics:
* `pdf-events`
* `pdf-events-dlq`

### 2. Install Python Dependencies
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Run the Pipeline
Open three terminals (with `.venv` activated):

```bash
# Terminal 1: File Watcher & Kafka Producer
python src/producer.py

# Terminal 2: Distributed Ray Worker & GPU Embedder
RAY_AUTH_MODE=disabled python src/worker.py

# Terminal 3: Semantic Search & RAG Interface
streamlit run src/app.py
```

Drop any `.pdf` file into `incoming_pdfs/` and query it at `http://localhost:8501`.

### 4. Run Storage Reconciliation Audit
Verify that every raw PDF in SeaweedFS is indexed in Qdrant:
```bash
python src/reconcile.py
```

## Service UIs
| Service | URL |
| :--- | :--- |
| Streamlit RAG App | `http://localhost:8501` |
| Redpanda Console | `http://localhost:8080` |
| Ray Dashboard | `http://localhost:8265` |
| Qdrant Dashboard | `http://localhost:6333/dashboard` |
| SeaweedFS Web UI | `http://localhost:8888` |