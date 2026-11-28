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