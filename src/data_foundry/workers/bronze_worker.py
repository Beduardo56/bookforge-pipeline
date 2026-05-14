import hashlib
import os
import signal

import redis as redis_lib

from data_foundry.storage import get_storage_client

STREAM = "bronze:jobs"
GROUP = "bronze-workers"
RESULTS_PREFIX = "bronze:results"


def _get_redis() -> redis_lib.Redis:
    return redis_lib.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/1"), decode_responses=False)


def _ensure_group(r: redis_lib.Redis) -> None:
    try:
        r.xgroup_create(STREAM, GROUP, id="$", mkstream=True)
    except redis_lib.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def main() -> None:
    r = _get_redis()
    _ensure_group(r)
    bronze = get_storage_client("bronze")
    worker_id = f"bronze-{os.getenv('HOSTNAME', 'local')}"

    running = True

    def _stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)

    print(f"[bronze-worker] {worker_id} ready — consuming from {STREAM}")
    while running:
        messages = r.xreadgroup(GROUP, worker_id, {STREAM: ">"}, count=1, block=5000)
        if not messages:
            continue
        for _stream, msgs in messages:
            for msg_id, data in msgs:
                code = data[b"code"].decode()
                dag_run_id = data[b"dag_run_id"].decode()
                try:
                    pdf_bytes = bronze.read_bytes(f"pdfs/{code}.pdf")
                    if len(pdf_bytes) <= 1000:
                        raise ValueError(f"PDF too small: {len(pdf_bytes)} bytes")
                    sha256 = hashlib.sha256(pdf_bytes).hexdigest()
                    bronze.write_json(f"{code}/hash.json", {
                        "code": code,
                        "sha256": sha256,
                        "size_bytes": len(pdf_bytes),
                    })
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, f"pass:{sha256}")
                    print(f"[bronze-worker] {code} → pass ({len(pdf_bytes)} bytes)")
                except Exception as exc:
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, f"fail:{exc}")
                    print(f"[bronze-worker] {code} → fail: {exc}")
                finally:
                    r.xack(STREAM, GROUP, msg_id)


if __name__ == "__main__":
    main()
