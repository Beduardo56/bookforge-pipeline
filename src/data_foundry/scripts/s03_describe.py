import base64
import os
import threading
import time

import fitz
from openai import OpenAI

from data_foundry.config import LLM_API_KEY, LLM_BASE_URL, LLM_MODEL, LLM_RATE_LIMIT_RPM
from data_foundry.storage import get_storage_client

MAX_PAGES = 1


class _TokenBucket:
    def __init__(self, rate_rpm: int):
        self._rate = rate_rpm
        self._tokens = float(rate_rpm)
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last
            self._tokens = min(self._rate, self._tokens + elapsed * self._rate / 60.0)
            self._last = now
            if self._tokens < 1:
                wait = (1.0 - self._tokens) * 60.0 / self._rate
                time.sleep(wait)
                self._tokens = 0.0
            else:
                self._tokens -= 1.0


_rate_limiter = _TokenBucket(LLM_RATE_LIMIT_RPM)


def _pdf_bytes_to_base64(pdf_bytes: bytes, max_pages: int = MAX_PAGES) -> list[str]:
    images = []
    try:
        doc = fitz.open(stream=pdf_bytes, filetype="pdf")
        for i in range(min(max_pages, len(doc))):
            page = doc[i]
            pix = page.get_pixmap(dpi=150)
            png_bytes = pix.tobytes("png")
            images.append(base64.b64encode(png_bytes).decode("utf-8"))
        doc.close()
    except Exception as e:
        print(f"  Error rendering PDF: {e}")
    return images


def _format_metadata(meta: dict) -> str:
    parts = []
    for key, value in meta.items():
        if value and key not in ("code", "download_url"):
            parts.append(f"- {key}: {value}")
    return "\n".join(parts)


def describe_document(images: list[str], title: str, metadata: dict | None = None) -> str | None:
    client = OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY)
    meta_ctx = ""
    if metadata:
        meta_ctx = f"\n\nDocument metadata:\n{_format_metadata(metadata)}\n"

    content: list[dict] = [
        {
            "type": "text",
            "text": (
                f"This document is titled '{title}'.{meta_ctx}\n"
                "Based on these pages and metadata, provide a concise description (2-3 sentences) "
                "of what this document is about. Include the main topic, methodology "
                "if visible, and key findings if apparent. Respond in Portuguese."
            ),
        }
    ]
    for b64 in images:
        content.append({"type": "image_url", "image_url": {"url": f"data:image/png;base64,{b64}"}})

    try:
        _rate_limiter.acquire()
        resp = client.chat.completions.create(
            model=LLM_MODEL,
            messages=[{"role": "user", "content": content}],
            timeout=120,
        )
        return resp.choices[0].message.content.strip()
    except Exception as e:
        print(f"  LLM error: {e}")
    return None


def _get_codes_to_process(bronze) -> list[str]:
    env_codes = os.getenv("DOCUMENT_CODES", "").strip()
    if env_codes:
        return [c.strip() for c in env_codes.split(",") if c.strip()]
    catalog = bronze.read_json("catalog_raw.json")
    return [entry["code"] for entry in catalog]


def _load_catalog_entry(bronze, code: str) -> dict:
    per_doc_key = f"catalog/{code}.json"
    if bronze.exists(per_doc_key):
        return bronze.read_json(per_doc_key)
    # Fallback: search in batch catalog_raw.json
    if bronze.exists("catalog_raw.json"):
        catalog = bronze.read_json("catalog_raw.json")
        for entry in catalog:
            if entry.get("code") == code:
                return entry
    return {"code": code, "title": code}


def main() -> None:
    bronze = get_storage_client("bronze")
    silver = get_storage_client("silver")

    codes = _get_codes_to_process(bronze)
    per_doc_mode = len(codes) == 1
    print(f"Describing {len(codes)} document(s) | model={LLM_MODEL} | per_doc={per_doc_mode}")

    # Batch mode: load shared descriptions for skip-checking
    descriptions: dict = {}
    if not per_doc_mode and silver.exists("descriptions.json"):
        descriptions = silver.read_json("descriptions.json")

    # Load metadata for LLM context
    metadata_raw: dict = {}
    if bronze.exists("metadata_raw.json"):
        metadata_raw = bronze.read_json("metadata_raw.json")

    for i, code in enumerate(codes):
        if not per_doc_mode and code in descriptions:
            print(f"[{i + 1}/{len(codes)}] {code} — already described, skipping")
            continue

        entry = _load_catalog_entry(bronze, code)
        title = entry.get("title", code)
        print(f"[{i + 1}/{len(codes)}] {title[:60]}...")

        pdf_key = f"pdfs/{code}.pdf"
        if not bronze.exists(pdf_key):
            print(f"  PDF not found: {pdf_key}")
            result = {"title": title, "description": None, "error": "pdf_not_found"}
        else:
            pdf_bytes = bronze.read_bytes(pdf_key)
            images = _pdf_bytes_to_base64(pdf_bytes)
            if not images:
                print("  Could not render pages")
                result = {"title": title, "description": None, "error": "render_failed"}
            else:
                meta = metadata_raw.get(code) or entry
                description = describe_document(images, title, meta)
                result = {"title": title, "description": description}
                if description:
                    print(f"  → {description[:100]}...")
                else:
                    print("  → No description generated")

        if per_doc_mode:
            silver.write_json(f"{code}/description.json", result)
        else:
            descriptions[code] = result
            silver.write_json("descriptions.json", descriptions)

    if not per_doc_mode:
        described = sum(1 for d in descriptions.values() if d.get("description"))
        print(f"\nDone. {described}/{len(descriptions)} documents described.")


if __name__ == "__main__":
    main()
