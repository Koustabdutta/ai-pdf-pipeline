import requests
import streamlit as st
from qdrant_client import QdrantClient

# Configuration
OLLAMA_EMBED_URL = "http://localhost:11434/api/embeddings"
OLLAMA_GEN_URL = "http://localhost:11434/api/generate"
EMBED_MODEL = "nomic-embed-text"
CHAT_MODEL = "qwen2.5:7b"
QDRANT_URL = "http://localhost:6333"
QDRANT_COLLECTION = "pdf_chunks"

st.set_page_config(page_title="Local AI PDF Pipeline", layout="wide")
st.title("Local AI PDF Search & RAG")
st.caption("Powered by SeaweedFS + Redpanda + Ray + Qdrant + Ollama (RTX 5070)")

qdrant = QdrantClient(url=QDRANT_URL)


def get_embedding(text: str) -> list[float]:
    resp = requests.post(
        OLLAMA_EMBED_URL,
        json={"model": EMBED_MODEL, "prompt": text},
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()["embedding"]


def generate_answer(question: str, context_chunks: list[str]) -> str:
    context = "\n\n---\n\n".join(context_chunks)
    prompt = (
        "Answer the question using ONLY the context below. "
        "If the answer is not in the context, say you don't know.\n\n"
        f"Context:\n{context}\n\n"
        f"Question: {question}\nAnswer:"
    )
    resp = requests.post(
        OLLAMA_GEN_URL,
        json={"model": CHAT_MODEL, "prompt": prompt, "stream": False},
        timeout=120,
    )
    resp.raise_for_status()
    return resp.json()["response"]


top_k = st.sidebar.slider("Chunks to retrieve (Top-K)", min_value=1, max_value=10, value=4)
query = st.text_input("Ask a question about your indexed PDFs:")

if query:
    with st.spinner("Searching Qdrant & generating answer on GPU..."):
        query_vector = get_embedding(query)
        results = qdrant.query_points(
            collection_name=QDRANT_COLLECTION,
            query=query_vector,
            limit=top_k,
        ).points

        if not results:
            st.warning("No matching chunks found in Qdrant.")
        else:
            context_texts = [hit.payload["text"] for hit in results]
            answer = generate_answer(query, context_texts)

            st.subheader("Answer")
            st.write(answer)

            st.subheader("Retrieved Sources")
            for i, hit in enumerate(results, start=1):
                p = hit.payload
                with st.expander(f"{i}. {p['filename']} (Page {p['page']}) — Score: {hit.score:.3f}"):
                    st.write(p["text"])
