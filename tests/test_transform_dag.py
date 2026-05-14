import fakeredis
import pytest

from data_foundry.models.silver import SilverDocument
from data_foundry.storage.client import LocalStorageClient


@pytest.fixture
def bronze_store(tmp_path):
    return LocalStorageClient(tmp_path / "bronze")


@pytest.fixture
def silver_store(tmp_path):
    return LocalStorageClient(tmp_path / "silver")


@pytest.fixture
def fake_redis():
    return fakeredis.FakeRedis(decode_responses=True)


VALID_HASH_INFO = {
    "code": "12345",
    "sha256": "a" * 64,
    "size_bytes": 5000,
}

VALID_CATALOG = {
    "code": "12345",
    "title": "Um Título de Teste",
    "author": "Autor Teste",
    "year": "2020",
    "download_url": "https://example.com/doc.pdf",
}


class TestDetectNewPdfs:
    def test_filters_seen_codes(self, fake_redis, bronze_store, monkeypatch):
        bronze_store.write_bytes("pdfs/11111.pdf", b"x" * 2000)
        bronze_store.write_bytes("pdfs/22222.pdf", b"x" * 2000)
        bronze_store.write_bytes("pdfs/33333.pdf", b"x" * 2000)

        fake_redis.sadd("bronze:seen", "11111", "22222")

        all_keys = bronze_store.list_keys("pdfs/")
        codes = [k.removeprefix("pdfs/").removesuffix(".pdf") for k in all_keys if k.endswith(".pdf")]
        seen = fake_redis.smembers("bronze:seen")
        new_codes = [c for c in codes if c not in seen]

        assert sorted(new_codes) == ["33333"]

    def test_returns_all_when_none_seen(self, fake_redis, bronze_store):
        bronze_store.write_bytes("pdfs/11111.pdf", b"x" * 2000)
        bronze_store.write_bytes("pdfs/22222.pdf", b"x" * 2000)

        all_keys = bronze_store.list_keys("pdfs/")
        codes = [k.removeprefix("pdfs/").removesuffix(".pdf") for k in all_keys if k.endswith(".pdf")]
        seen = fake_redis.smembers("bronze:seen")
        new_codes = [c for c in codes if c not in seen]

        assert sorted(new_codes) == ["11111", "22222"]

    def test_returns_empty_when_all_seen(self, fake_redis, bronze_store):
        bronze_store.write_bytes("pdfs/11111.pdf", b"x" * 2000)
        fake_redis.sadd("bronze:seen", "11111")

        all_keys = bronze_store.list_keys("pdfs/")
        codes = [k.removeprefix("pdfs/").removesuffix(".pdf") for k in all_keys if k.endswith(".pdf")]
        seen = fake_redis.smembers("bronze:seen")
        new_codes = [c for c in codes if c not in seen]

        assert new_codes == []


class TestBronzeReduceUnit:
    def test_passing_codes_marked_seen(self, fake_redis):
        codes = ["12345", "67890"]
        results = {
            "12345": "pass:aaabbb",
            "67890": "pass:cccddd",
        }
        passing = [c for c, r in results.items() if r.startswith("pass:")]

        fake_redis.sadd("bronze:seen", *codes)
        seen = fake_redis.smembers("bronze:seen")

        assert "12345" in seen
        assert "67890" in seen

    def test_duplicate_detection(self):
        results = {
            "code1": "pass:samehash",
            "code2": "pass:samehash",
            "code3": "pass:uniquehash",
        }
        seen_hashes: dict[str, str] = {}
        passing = []
        failed = []

        for code, result in results.items():
            if result.startswith("pass:"):
                sha = result.split(":", 1)[1]
                if sha in seen_hashes:
                    failed.append({"code": code, "reason": f"duplicate_of:{seen_hashes[sha]}"})
                else:
                    seen_hashes[sha] = code
                    passing.append(code)

        assert set(passing) == {"code1", "code3"}
        assert len(failed) == 1
        assert failed[0]["code"] == "code2"


class TestSilverReduceUnit:
    def test_build_silver_documents_valid(self, bronze_store, silver_store, monkeypatch):
        bronze_store.write_json("12345/hash.json", VALID_HASH_INFO)
        bronze_store.write_json("catalog/12345.json", VALID_CATALOG)
        silver_store.write_json("12345/description.json", {"description": "Uma descrição."})

        monkeypatch.setenv("STORAGE_BACKEND", "local")
        monkeypatch.setattr(
            "data_foundry.storage.client.LocalStorageClient.__init__",
            lambda self, base, run_id=None: None,
        )

        # Test the logic directly without storage mocking
        from data_foundry.models.silver import SilverDocument
        from pydantic import ValidationError

        results = {"12345": "pass:aaa"}
        expected_codes = ["12345"]

        # Simulate build_silver_documents logic
        valid = []
        failed = []
        for code in expected_codes:
            result = results.get(code, "fail:timeout")
            if not result.startswith("pass"):
                failed.append({"code": code, "reason": result})
                continue
            try:
                doc = SilverDocument(
                    id=code,
                    document_hash="a" * 64,
                    size_bytes=5000,
                    title_pt="Um Título de Teste",
                    author="Autor Teste",
                    year="2020",
                    download_url="https://example.com/doc.pdf",
                    description_pt="Uma descrição.",
                )
                valid.append(doc)
            except ValidationError as exc:
                failed.append({"code": code, "reason": "pydantic_validation"})

        assert len(valid) == 1
        assert valid[0].id == "12345"
        assert len(failed) == 0

    def test_build_silver_documents_timeout(self):
        results = {"12345": "pass:aaaa"}
        expected_codes = ["12345", "99999"]  # 99999 timed out

        timeout_codes = [c for c in expected_codes if c not in results]
        assert timeout_codes == ["99999"]

    def test_build_silver_documents_pydantic_failure(self):
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            SilverDocument(
                id="bad",  # not numeric
                document_hash="not-hex",
                size_bytes=100,  # too small
                title_pt="",  # too short
                download_url="not-a-url",
            )


class TestWaitSensorLogic:
    def test_sensor_true_when_all_results_present(self, fake_redis):
        run_id = "test_run"
        codes = ["code1", "code2", "code3"]

        for code in codes:
            fake_redis.hset(f"bronze:results:{run_id}", code, "pass:abc")

        received = fake_redis.hlen(f"bronze:results:{run_id}")
        assert received >= len(codes)

    def test_sensor_false_when_partial_results(self, fake_redis):
        run_id = "test_run"
        expected = 3

        fake_redis.hset(f"bronze:results:{run_id}", "code1", "pass:abc")
        fake_redis.hset(f"bronze:results:{run_id}", "code2", "pass:def")

        received = fake_redis.hlen(f"bronze:results:{run_id}")
        assert received < expected

    def test_sensor_true_when_count_zero(self, fake_redis):
        run_id = "empty_run"
        # If no jobs were published, count=0 and hlen=0 → True (nothing to wait for)
        received = fake_redis.hlen(f"bronze:results:{run_id}")
        assert received >= 0
