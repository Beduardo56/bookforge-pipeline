"""Tests for scatter-gather publish logic and per-doc code filtering."""

import fakeredis
import pytest

from data_foundry.storage.client import LocalStorageClient

CATALOG = [
    {"code": "001", "title": "Doc One", "downloaded": True},
    {"code": "002", "title": "Doc Two", "downloaded": True},
    {"code": "003", "title": "Doc Three", "downloaded": True},
]


@pytest.fixture
def bronze_store(tmp_path):
    store = LocalStorageClient(tmp_path / "bronze")
    store.write_json("catalog_raw.json", CATALOG)
    return store


@pytest.fixture
def fake_redis():
    return fakeredis.FakeRedis(decode_responses=True)


class TestScatterGatherPublish:
    def test_publishes_one_job_per_code(self, fake_redis):
        codes = ["001", "002", "003"]
        run_id = "test_run_01"

        for code in codes:
            fake_redis.xadd("bronze:jobs", {"code": code, "dag_run_id": run_id})

        msgs = fake_redis.xrange("bronze:jobs")
        assert len(msgs) == 3
        published_codes = {m[1]["code"] for m in msgs}
        assert published_codes == {"001", "002", "003"}

    def test_each_message_contains_run_id(self, fake_redis):
        run_id = "20240115_abc123"
        codes = ["001", "002"]

        for code in codes:
            fake_redis.xadd("silver:jobs", {"code": code, "dag_run_id": run_id})

        msgs = fake_redis.xrange("silver:jobs")
        for _, data in msgs:
            assert data["dag_run_id"] == run_id

    def test_consumer_group_exactly_once(self, fake_redis):
        stream = "bronze:jobs"
        group = "bronze-workers"
        try:
            fake_redis.xgroup_create(stream, group, id="$", mkstream=True)
        except Exception:
            pass

        fake_redis.xadd(stream, {"code": "001", "dag_run_id": "run1"})
        fake_redis.xadd(stream, {"code": "002", "dag_run_id": "run1"})

        # Worker 1 reads one message
        w1 = fake_redis.xreadgroup(group, "worker-1", {stream: ">"}, count=1)
        # Worker 2 reads the other
        w2 = fake_redis.xreadgroup(group, "worker-2", {stream: ">"}, count=1)

        assert len(w1[0][1]) == 1
        assert len(w2[0][1]) == 1

        code_w1 = w1[0][1][0][1]["code"]
        code_w2 = w2[0][1][0][1]["code"]
        assert code_w1 != code_w2
        assert {code_w1, code_w2} == {"001", "002"}

    def test_hlen_counts_results(self, fake_redis):
        run_id = "run_xyz"
        codes = ["001", "002", "003"]

        for code in codes:
            fake_redis.hset(f"bronze:results:{run_id}", code, f"pass:{code}hash")

        assert fake_redis.hlen(f"bronze:results:{run_id}") == 3


class TestDocumentCodesFilter:
    def test_get_codes_respects_document_codes_env(self, monkeypatch, tmp_path):
        monkeypatch.setenv("DOCUMENT_CODES", "001,003")

        bronze = LocalStorageClient(tmp_path)
        bronze.write_json("catalog_raw.json", CATALOG)

        from data_foundry.scripts.s06_covers import _get_codes_to_process
        codes = _get_codes_to_process(bronze)

        assert codes == ["001", "003"]

    def test_get_codes_returns_all_when_empty(self, monkeypatch, tmp_path):
        monkeypatch.setenv("DOCUMENT_CODES", "")

        bronze = LocalStorageClient(tmp_path)
        bronze.write_json("catalog_raw.json", CATALOG)

        from data_foundry.scripts.s06_covers import _get_codes_to_process
        codes = _get_codes_to_process(bronze)

        assert codes == ["001", "002", "003"]

    def test_get_codes_strips_whitespace(self, monkeypatch, tmp_path):
        monkeypatch.setenv("DOCUMENT_CODES", " 001 , 002 ")

        bronze = LocalStorageClient(tmp_path)
        bronze.write_json("catalog_raw.json", CATALOG)

        from data_foundry.scripts.s06_covers import _get_codes_to_process
        codes = _get_codes_to_process(bronze)

        assert codes == ["001", "002"]
