
import pytest

from data_foundry.storage.client import LocalStorageClient
from data_foundry.storage import get_storage_client


@pytest.fixture
def store(tmp_path):
    return LocalStorageClient(tmp_path)


@pytest.fixture
def store_with_runid(tmp_path):
    return LocalStorageClient(tmp_path, run_id="20240115_abc123")


class TestLocalStorageClient:
    def test_write_and_read_json(self, store):
        data = {"key": "value", "list": [1, 2, 3]}
        store.write_json("test.json", data)
        result = store.read_json("test.json")
        assert result == data

    def test_write_and_read_bytes(self, store):
        data = b"\x89PNG\r\n"
        store.write_bytes("image.png", data)
        result = store.read_bytes("image.png")
        assert result == data

    def test_exists_returns_true(self, store):
        store.write_json("file.json", {})
        assert store.exists("file.json") is True

    def test_exists_returns_false(self, store):
        assert store.exists("nonexistent.json") is False

    def test_list_keys(self, store):
        store.write_bytes("pdfs/001.pdf", b"pdf1")
        store.write_bytes("pdfs/002.pdf", b"pdf2")
        store.write_bytes("other.json", b"{}")

        keys = store.list_keys("pdfs/")
        assert sorted(keys) == ["pdfs/001.pdf", "pdfs/002.pdf"]

    def test_list_keys_empty_prefix(self, store):
        store.write_json("a.json", {})
        keys = store.list_keys("nonexistent/")
        assert keys == []

    def test_nested_key_creates_dirs(self, store):
        store.write_bytes("covers/deep/file.png", b"data")
        assert store.exists("covers/deep/file.png")

    def test_run_id_prefix_isolates_data(self, tmp_path):
        store_a = LocalStorageClient(tmp_path, run_id="run_a")
        store_b = LocalStorageClient(tmp_path, run_id="run_b")

        store_a.write_json("data.json", {"source": "a"})
        store_b.write_json("data.json", {"source": "b"})

        assert store_a.read_json("data.json")["source"] == "a"
        assert store_b.read_json("data.json")["source"] == "b"
        assert not store_a.exists("nonexistent.json")

    def test_write_json_unicode(self, store):
        data = {"title": "Título em Português com acentos: ção"}
        store.write_json("unicode.json", data)
        result = store.read_json("unicode.json")
        assert result["title"] == data["title"]


class TestGetStorageClientFactory:
    def test_returns_local_client_by_default(self, monkeypatch):
        monkeypatch.delenv("STORAGE_BACKEND", raising=False)
        client = get_storage_client("bronze")
        assert isinstance(client, LocalStorageClient)

    def test_returns_local_client_when_explicit(self, monkeypatch):
        monkeypatch.setenv("STORAGE_BACKEND", "local")
        client = get_storage_client("silver")
        assert isinstance(client, LocalStorageClient)

    def test_local_client_base_path(self, monkeypatch):
        monkeypatch.setenv("STORAGE_BACKEND", "local")
        client = get_storage_client("bronze")
        assert "bronze" in str(client._base)

    def test_s3_client_requires_bucket_env(self, monkeypatch):
        monkeypatch.setenv("STORAGE_BACKEND", "s3")
        monkeypatch.delenv("S3_BUCKET_BRONZE", raising=False)
        with pytest.raises(KeyError):
            get_storage_client("bronze")
