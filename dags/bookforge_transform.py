import json
import os
import smtplib
from datetime import datetime, timedelta
from email.message import EmailMessage

import redis as redis_lib
from airflow.decorators import dag, task
from airflow.sensors.python import PythonSensor
from airflow.utils.trigger_rule import TriggerRule

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/1")
ALERT_EMAIL = os.getenv("AIRFLOW_ALERT_EMAIL", "ops@bookforge.local")
SMTP_HOST = os.getenv("AIRFLOW__SMTP__SMTP_HOST", "mailhog")
SMTP_PORT = int(os.getenv("AIRFLOW__SMTP__SMTP_PORT", "1025"))


def _redis() -> redis_lib.Redis:
    return redis_lib.from_url(REDIS_URL, decode_responses=True)


def _send_alert(subject: str, body: str) -> None:
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = "airflow@bookforge.local"
    msg["To"] = ALERT_EMAIL
    msg.set_content(body)
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
            server.send_message(msg)
        print(f"Alert sent: {subject}")
    except Exception as e:
        print(f"Failed to send alert ({e}): {subject}")


@dag(
    dag_id="bookforge_transform",
    schedule="*/2 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["bookforge", "v2"],
)
def bookforge_transform():

    @task
    def warm_up_redis() -> int:
        """Rebuild bronze:seen and bronze:hashes from MinIO after a Redis restart."""
        from data_foundry.storage import get_storage_client
        r = _redis()
        bronze = get_storage_client("bronze")

        hash_keys = [k for k in bronze.list_keys("") if k.endswith("/hash.json")]
        rebuilt = 0
        for key in hash_keys:
            code = key.split("/")[0]
            try:
                data = bronze.read_json(key)
                r.sadd("bronze:seen", code)
                r.hsetnx("bronze:hashes", data["sha256"], code)
                rebuilt += 1
            except Exception as exc:
                print(f"warm_up: skipping {key}: {exc}")

        print(f"warm_up_redis: {rebuilt} codes indexed from MinIO")
        return rebuilt

    @task
    def detect_new_pdfs() -> list[str]:
        from data_foundry.storage import get_storage_client
        r = _redis()
        bronze = get_storage_client("bronze")
        all_keys = bronze.list_keys("pdfs/")
        codes = [
            k.removeprefix("pdfs/").removesuffix(".pdf")
            for k in all_keys
            if k.endswith(".pdf")
        ]
        seen = r.smembers("bronze:seen")
        new_codes = [c for c in codes if c not in seen]
        print(f"detect_new_pdfs: {len(codes)} total, {len(new_codes)} new")
        return new_codes

    @task.branch
    def route(codes: list[str]) -> str:
        return "publish_bronze_jobs" if codes else "pipeline_idle"

    @task
    def pipeline_idle() -> None:
        print("No new PDFs detected. Pipeline idle.")

    @task
    def publish_bronze_jobs(codes: list[str], **context) -> dict:
        r = _redis()
        run_id = context["dag_run"].run_id
        for code in codes:
            r.xadd("bronze:jobs", {"code": code, "dag_run_id": run_id})
        print(f"publish_bronze_jobs: published {len(codes)} jobs for run {run_id}")
        return {"codes": codes, "run_id": run_id, "count": len(codes)}

    def _wait_bronze(**context) -> bool:
        r = _redis()
        ti = context["ti"]
        info = ti.xcom_pull(task_ids="publish_bronze_jobs")
        if not info:
            return False
        received = r.hlen(f"bronze:results:{info['run_id']}")
        print(f"wait_bronze: {received}/{info['count']} results")
        return received >= info["count"]

    wait_bronze = PythonSensor(
        task_id="wait_bronze_results",
        python_callable=_wait_bronze,
        poke_interval=15,
        timeout=300,
        soft_fail=True,
        mode="reschedule",
    )

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def bronze_reduce(job_info: dict) -> dict:
        from data_foundry.storage import get_storage_client
        r = _redis()
        bronze = get_storage_client("bronze")
        run_id = job_info["run_id"]

        results = r.hgetall(f"bronze:results:{run_id}")
        passing: list[str] = []
        failed: list[dict] = []

        for code, result in results.items():
            if result.startswith("fail"):
                failed.append({"code": code, "reason": result})
                bronze.write_json(f"quarantine/{code}.json", {"code": code, "reason": result})
            elif result.startswith("pass:"):
                sha = result.split(":", 1)[1]
                # HSETNX is atomic — safe across parallel workers and across runs
                is_new = r.hsetnx("bronze:hashes", sha, code)
                if not is_new:
                    canonical = r.hget("bronze:hashes", sha)
                    reason = f"duplicate_of:{canonical}"
                    failed.append({"code": code, "reason": reason})
                    bronze.write_json(f"quarantine/{code}.json", {"code": code, "reason": reason})
                else:
                    passing.append(code)

        # Codes that never reported (worker timeout)
        for code in job_info["codes"]:
            if code not in results:
                failed.append({"code": code, "reason": "timeout"})
                bronze.write_json(f"quarantine/{code}.json", {"code": code, "reason": "timeout"})

        # Mark all dispatched codes as seen (prevents reprocessing on retry)
        if job_info["codes"]:
            r.sadd("bronze:seen", *job_info["codes"])

        if failed:
            body = "\n".join(f"  {f['code']}: {f['reason']}" for f in failed)
            _send_alert(
                f"[BookForge] Bronze failures in run {run_id}",
                f"The following codes failed or were quarantined:\n{body}",
            )

        print(f"bronze_reduce: {len(passing)} passing, {len(failed)} failed/quarantined")
        return {"passing": passing, "failed": failed, "run_id": run_id}

    @task
    def publish_silver_jobs(bronze_result: dict) -> dict:
        r = _redis()
        run_id = bronze_result["run_id"]
        for code in bronze_result["passing"]:
            r.xadd("silver:jobs", {"code": code, "dag_run_id": run_id})
        count = len(bronze_result["passing"])
        print(f"publish_silver_jobs: published {count} jobs for run {run_id}")
        return {"codes": bronze_result["passing"], "run_id": run_id, "count": count}

    def _wait_silver(**context) -> bool:
        r = _redis()
        ti = context["ti"]
        info = ti.xcom_pull(task_ids="publish_silver_jobs")
        if not info:
            return False
        received = r.hlen(f"silver:results:{info['run_id']}")
        print(f"wait_silver: {received}/{info['count']} results")
        return received >= info["count"]

    wait_silver = PythonSensor(
        task_id="wait_silver_results",
        python_callable=_wait_silver,
        poke_interval=30,
        timeout=1800,
        soft_fail=True,
        mode="reschedule",
    )

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def silver_reduce(job_info: dict) -> dict:
        from data_foundry.scripts.quality.run_silver_checks import build_silver_documents
        from data_foundry.storage import get_storage_client
        r = _redis()
        silver = get_storage_client("silver")
        run_id = job_info["run_id"]

        results = r.hgetall(f"silver:results:{run_id}")
        valid_docs, failed = build_silver_documents(results, job_info["codes"])

        # Merge with existing documents — keep all previous books, update any reprocessed ones
        existing: dict[str, dict] = {}
        if silver.exists("documents.jsonl"):
            for line in silver.read_bytes("documents.jsonl").decode().splitlines():
                if line.strip():
                    rec = json.loads(line)
                    existing[rec["id"]] = rec

        for doc in valid_docs:
            existing[doc.id] = doc.model_dump(mode="json")

        lines = "\n".join(
            json.dumps(rec, ensure_ascii=False)
            for rec in existing.values()
        )
        silver.write_bytes("documents.jsonl", lines.encode())

        if failed:
            body = "\n".join(f"  {f['code']}: {f['reason']}" for f in failed)
            _send_alert(
                f"[BookForge] Silver failures in run {run_id}",
                f"The following codes failed validation:\n{body}",
            )

        print(f"silver_reduce: {len(valid_docs)} new/updated, {len(existing)} total, {len(failed)} failed")
        return {"valid": len(existing), "failed": len(failed), "run_id": run_id}

    @task
    def gold_assemble(silver_result: dict) -> None:
        import io
        import pandas as pd
        from data_foundry.scripts.s07_localized_catalog import main as build_localized
        from data_foundry.scripts.s08_universal_metadata import main as build_universal
        from data_foundry.scripts.registry.snapshot_run import snapshot
        from data_foundry.storage import get_storage_client

        run_id = silver_result["run_id"]
        gold = get_storage_client("gold")
        build_localized()
        build_universal()

        loc_rows = gold.read_json("localized_catalog.json")
        uni_rows = gold.read_json("universal_metadata.json")

        loc_ids = {r["id"] for r in loc_rows}
        uni_ids = {r["id"] for r in uni_rows}
        if loc_ids != uni_ids:
            raise ValueError(
                f"Gold ID mismatch: localized={len(loc_ids)}, universal={len(uni_ids)}"
            )

        loc_df = pd.json_normalize(loc_rows)
        uni_df = pd.json_normalize(uni_rows)
        books_df = loc_df.merge(uni_df, on="id", how="inner")

        buf = io.BytesIO()
        books_df.to_parquet(buf, index=False, engine="pyarrow")
        gold.write_bytes("books.parquet", buf.getvalue())

        snapshot(run_id)

        print(
            f"gold_assemble: {len(books_df)} books written to books.parquet "
            f"(run={run_id})"
        )

    # ── DAG wiring ────────────────────────────────────────────────────────────
    warmed = warm_up_redis()
    codes = detect_new_pdfs()
    branch = route(codes)
    idle = pipeline_idle()
    job_info = publish_bronze_jobs(codes)

    warmed >> codes
    branch >> [job_info, idle]
    job_info >> wait_bronze

    bronze_result = bronze_reduce(job_info)
    wait_bronze >> bronze_result

    silver_info = publish_silver_jobs(bronze_result)
    silver_info >> wait_silver

    silver_result = silver_reduce(silver_info)
    wait_silver >> silver_result

    gold_assemble(silver_result)


bookforge_transform()
