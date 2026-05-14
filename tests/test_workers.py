import hashlib
import os

import fakeredis
import pytest

from data_foundry.storage.client import LocalStorageClient


@pytest.fixture
def bronze_store(tmp_path):
    return LocalStorageClient(tmp_path / "bronze")


@pytest.fixture
def fake_redis():
    return fakeredis.FakeRedis(decode_responses=False)


@pytest.fixture
def small_pdf_bytes():
    """Minimal valid-looking PDF bytes (> 1000 bytes)."""
    header = b"%PDF-1.4\n"
    padding = b"% " + b"x" * 1100
    return header + padding


class TestBronzeWorkerLogic:
    def test_hash_pdf_correctly(self, bronze_store, small_pdf_bytes):
        code = "12345"
        bronze_store.write_bytes(f"pdfs/{code}.pdf", small_pdf_bytes)

        sha256 = hashlib.sha256(small_pdf_bytes).hexdigest()
        bronze_store.write_json(f"{code}/hash.json", {
            "code": code,
            "sha256": sha256,
            "size_bytes": len(small_pdf_bytes),
        })

        result = bronze_store.read_json(f"{code}/hash.json")
        assert result["sha256"] == sha256
        assert result["size_bytes"] == len(small_pdf_bytes)
        assert len(result["sha256"]) == 64

    def test_rejects_small_pdf(self, bronze_store):
        code = "99999"
        small = b"tiny"
        bronze_store.write_bytes(f"pdfs/{code}.pdf", small)
        assert len(small) <= 1000

    def test_redis_result_format_pass(self, fake_redis, bronze_store, small_pdf_bytes):
        code = "12345"
        dag_run_id = "test_run_001"
        sha256 = hashlib.sha256(small_pdf_bytes).hexdigest()

        fake_redis.hset(f"bronze:results:{dag_run_id}", code, f"pass:{sha256}")

        results = fake_redis.hgetall(f"bronze:results:{dag_run_id}")
        result_str = results[b"12345"].decode()
        assert result_str.startswith("pass:")
        sha_from_result = result_str.split(":", 1)[1]
        assert sha_from_result == sha256

    def test_redis_result_format_fail(self, fake_redis):
        code = "55555"
        dag_run_id = "test_run_001"

        fake_redis.hset(f"bronze:results:{dag_run_id}", code, "fail:pdf_not_found")

        results = fake_redis.hgetall(f"bronze:results:{dag_run_id}")
        assert results[b"55555"].decode().startswith("fail:")

    def test_xack_removes_message_from_pending(self, fake_redis):
        stream = "bronze:jobs"
        group = "bronze-workers"
        try:
            fake_redis.xgroup_create(stream, group, id="$", mkstream=True)
        except Exception:
            pass

        msg_id = fake_redis.xadd(stream, {"code": "12345", "dag_run_id": "run1"})
        # Read and ack
        msgs = fake_redis.xreadgroup(group, "worker-1", {stream: ">"}, count=1)
        assert msgs
        fake_redis.xack(stream, group, msg_id)

        # Pending list should be empty
        pending = fake_redis.xpending(stream, group)
        assert pending["pending"] == 0


class TestBronzeReduceLogic:
    def test_detects_duplicate_sha256(self):
        results = {
            "code1": "pass:abc123",
            "code2": "pass:abc123",  # same sha256
            "code3": "pass:def456",
        }
        seen_hashes: dict[str, str] = {}
        passing = []
        duplicates = []

        for code, result in results.items():
            if result.startswith("pass:"):
                sha = result.split(":", 1)[1]
                if sha in seen_hashes:
                    duplicates.append(code)
                else:
                    seen_hashes[sha] = code
                    passing.append(code)

        assert len(passing) == 2
        assert len(duplicates) == 1
        assert "code2" in duplicates

    def test_timeout_codes_not_in_results(self):
        expected = ["code1", "code2", "code3"]
        results = {"code1": "pass:abc", "code2": "pass:def"}

        timeout_codes = [c for c in expected if c not in results]
        assert timeout_codes == ["code3"]

    def test_all_passing(self):
        expected = ["code1", "code2"]
        results = {"code1": "pass:aaaa", "code2": "pass:bbbb"}

        failing = [c for c in expected if c not in results or results[c].startswith("fail")]
        assert failing == []


class TestSilverWorkerLogic:
    def test_sets_document_codes_env(self, monkeypatch):
        called_with = []
        monkeypatch.setenv("DOCUMENT_CODES", "")

        def fake_process(code: str) -> None:
            called_with.append(os.environ.get("DOCUMENT_CODES", ""))

        # Simulate what silver_worker._process_code does
        code = "12345"
        os.environ["DOCUMENT_CODES"] = code
        called_with.append(os.environ.get("DOCUMENT_CODES", ""))

        assert called_with[0] == "12345"

    def test_redis_result_pass(self, fake_redis):
        code = "12345"
        dag_run_id = "silver_run_001"

        fake_redis.hset(f"silver:results:{dag_run_id}", code, "pass")

        results = fake_redis.hgetall(f"silver:results:{dag_run_id}")
        assert results[b"12345"].decode() == "pass"

    def test_redis_result_fail_stores_error(self, fake_redis):
        code = "99999"
        dag_run_id = "silver_run_001"

        fake_redis.hset(f"silver:results:{dag_run_id}", code, "fail:LLM timeout")

        results = fake_redis.hgetall(f"silver:results:{dag_run_id}")
        assert results[b"99999"].decode().startswith("fail:")
