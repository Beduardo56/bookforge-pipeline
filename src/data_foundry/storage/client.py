import json
import os
from pathlib import Path
from typing import Protocol, runtime_checkable

import boto3
from botocore.exceptions import ClientError


@runtime_checkable
class StorageClient(Protocol):
    def read_json(self, key: str) -> dict | list: ...
    def write_json(self, key: str, data: dict | list) -> None: ...
    def write_bytes(self, key: str, data: bytes) -> None: ...
    def read_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...
    def list_keys(self, prefix: str) -> list[str]: ...


class LocalStorageClient:
    def __init__(self, base_dir: Path, run_id: str | None = None):
        self._base = base_dir / run_id if run_id else base_dir
        self._base.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        p = self._base / key
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def read_json(self, key: str) -> dict | list:
        with open(self._path(key), encoding="utf-8") as f:
            return json.load(f)

    def write_json(self, key: str, data: dict | list) -> None:
        with open(self._path(key), "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)

    def write_bytes(self, key: str, data: bytes) -> None:
        self._path(key).write_bytes(data)

    def read_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return (self._base / key).exists()

    def list_keys(self, prefix: str) -> list[str]:
        prefix_clean = prefix.rstrip("/")
        target = self._base / prefix_clean if prefix_clean else self._base
        if target.is_dir():
            return sorted(
                str(p.relative_to(self._base))
                for p in target.rglob("*")
                if p.is_file()
            )
        parent = target.parent
        pattern = target.name + "*"
        return sorted(
            str(p.relative_to(self._base))
            for p in parent.glob(pattern)
            if p.is_file()
        )


class S3StorageClient:
    def __init__(self, bucket: str, run_id: str | None = None):
        self._bucket = bucket
        self._prefix = f"{run_id}/" if run_id else ""
        endpoint = os.getenv("AWS_ENDPOINT_URL")
        self._s3 = boto3.client("s3", endpoint_url=endpoint)

    def _key(self, key: str) -> str:
        return f"{self._prefix}{key}"

    def read_json(self, key: str) -> dict | list:
        obj = self._s3.get_object(Bucket=self._bucket, Key=self._key(key))
        return json.loads(obj["Body"].read())

    def write_json(self, key: str, data: dict | list) -> None:
        body = json.dumps(data, ensure_ascii=False, indent=2).encode()
        self._s3.put_object(Bucket=self._bucket, Key=self._key(key), Body=body)

    def write_bytes(self, key: str, data: bytes) -> None:
        self._s3.put_object(Bucket=self._bucket, Key=self._key(key), Body=data)

    def read_bytes(self, key: str) -> bytes:
        obj = self._s3.get_object(Bucket=self._bucket, Key=self._key(key))
        return obj["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self._s3.head_object(Bucket=self._bucket, Key=self._key(key))
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
                return False
            raise

    def list_keys(self, prefix: str) -> list[str]:
        resp = self._s3.list_objects_v2(
            Bucket=self._bucket, Prefix=f"{self._prefix}{prefix}"
        )
        return sorted(
            o["Key"].removeprefix(self._prefix) for o in resp.get("Contents", [])
        )
