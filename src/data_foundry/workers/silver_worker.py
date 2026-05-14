import os
import signal

import redis as redis_lib

STREAM = "silver:jobs"
GROUP = "silver-workers"
RESULTS_PREFIX = "silver:results"


def _get_redis() -> redis_lib.Redis:
    return redis_lib.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/1"), decode_responses=False)


def _ensure_group(r: redis_lib.Redis) -> None:
    try:
        r.xgroup_create(STREAM, GROUP, id="$", mkstream=True)
    except redis_lib.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


def _process_code(code: str) -> None:
    os.environ["DOCUMENT_CODES"] = code
    # Reimport so modules read fresh DOCUMENT_CODES from env
    import importlib
    from data_foundry.scripts import s03_describe, s04_translate
    from data_foundry.scripts import s05_translate_descriptions, s06_covers
    for mod in [s03_describe, s04_translate, s05_translate_descriptions, s06_covers]:
        importlib.reload(mod)
    s03_describe.main()
    s04_translate.main()
    s05_translate_descriptions.main()
    s06_covers.main()


def main() -> None:
    r = _get_redis()
    _ensure_group(r)
    worker_id = f"silver-{os.getenv('HOSTNAME', 'local')}"

    running = True

    def _stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)

    print(f"[silver-worker] {worker_id} ready — consuming from {STREAM}")
    while running:
        messages = r.xreadgroup(GROUP, worker_id, {STREAM: ">"}, count=1, block=5000)
        if not messages:
            continue
        for _stream, msgs in messages:
            for msg_id, data in msgs:
                code = data[b"code"].decode()
                dag_run_id = data[b"dag_run_id"].decode()
                try:
                    _process_code(code)
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, "pass")
                    print(f"[silver-worker] {code} → pass")
                except Exception as exc:
                    r.hset(f"{RESULTS_PREFIX}:{dag_run_id}", code, f"fail:{exc}")
                    print(f"[silver-worker] {code} → fail: {exc}")
                finally:
                    r.xack(STREAM, GROUP, msg_id)


if __name__ == "__main__":
    main()
