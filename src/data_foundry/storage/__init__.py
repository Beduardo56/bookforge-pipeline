import os
from pathlib import Path

from data_foundry.storage.client import LocalStorageClient, S3StorageClient, StorageClient


def get_storage_client(
    layer: str,
    run_id: str | None = None,
) -> StorageClient:
    backend = os.getenv("STORAGE_BACKEND", "local")
    if backend == "s3":
        bucket = os.environ[f"S3_BUCKET_{layer.upper()}"]
        return S3StorageClient(bucket, run_id)
    base = Path(__file__).resolve().parents[3] / "data" / layer
    return LocalStorageClient(base, run_id)


__all__ = ["get_storage_client", "StorageClient", "LocalStorageClient", "S3StorageClient"]
