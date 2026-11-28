import boto3
from botocore.config import Config
from qdrant_client import QdrantClient

S3_ENDPOINT = "http://localhost:9000"
S3_BUCKET = "raw-pdfs"
QDRANT_URL = "http://localhost:6333"
QDRANT_COLLECTION = "pdf_chunks"

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id="any",
    aws_secret_access_key="any",
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}),
)
qdrant = QdrantClient(url=QDRANT_URL)

# 1. Fetch all raw PDF keys from SeaweedFS
s3_response = s3.list_objects_v2(Bucket=S3_BUCKET)
s3_keys = {obj["Key"] for obj in s3_response.get("Contents", [])}

# 2. Fetch all indexed s3_keys from Qdrant
indexed_keys = set()
offset = None
while True:
    points, offset = qdrant.scroll(
        collection_name=QDRANT_COLLECTION,
        limit=100,
        offset=offset,
        with_payload=["s3_key"],
        with_vectors=False,
    )
    for p in points:
        if p.payload and "s3_key" in p.payload:
            indexed_keys.add(p.payload["s3_key"])
    if offset is None:
        break

missing = s3_keys - indexed_keys

print("=== Pipeline Reconciliation Report ===")
print(f"Raw PDFs in SeaweedFS : {len(s3_keys)}")
print(f"Indexed PDFs in Qdrant: {len(indexed_keys)}")
print(f"Missing / Failed PDFs : {len(missing)}")
for key in sorted(missing):
    print(f"  - {key}")
