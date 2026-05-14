import os

from openai import OpenAI

from data_foundry.config import LLM_API_KEY, LLM_BASE_URL, LLM_MODEL
from data_foundry.storage import get_storage_client

TARGET_LANGUAGES = {"en": "English", "es": "Spanish", "fr": "French"}


def translate_title(title: str, target_lang: str, metadata: dict | None = None) -> str | None:
    client = OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY)
    meta_ctx = ""
    if metadata:
        parts = [
            f"{k}: {v}"
            for k, v in metadata.items()
            if v and k not in ("code", "download_url", "title")
        ]
        if parts:
            meta_ctx = "\n\nContext about this document:\n" + "\n".join(f"- {p}" for p in parts) + "\n"

    prompt = (
        f"Translate the following Portuguese title to {target_lang}. "
        f"Return ONLY the translated title, nothing else.{meta_ctx}\n\n"
        f"Title: {title}"
    )

    try:
        resp = client.chat.completions.create(
            model=LLM_MODEL,
            messages=[{"role": "user", "content": prompt}],
            timeout=60,
        )
        result = resp.choices[0].message.content.strip().strip("\"'")
        if "\n" in result:
            result = result.split("\n")[0].strip()
        return result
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
    print(f"Translating {len(codes)} title(s) to {', '.join(TARGET_LANGUAGES.values())} | model={LLM_MODEL}")

    # Batch mode: load shared translations for skip-checking
    translations: dict = {}
    if not per_doc_mode and silver.exists("translations.json"):
        translations = silver.read_json("translations.json")

    metadata_raw: dict = {}
    if bronze.exists("metadata_raw.json"):
        metadata_raw = bronze.read_json("metadata_raw.json")

    for i, code in enumerate(codes):
        if not per_doc_mode and code in translations:
            entry = _load_catalog_entry(bronze, code)
            print(f"[{i + 1}/{len(codes)}] {entry.get('title', code)[:50]} — already translated, skipping")
            continue

        entry = _load_catalog_entry(bronze, code)
        title = entry.get("title", code)
        print(f"[{i + 1}/{len(codes)}] {title[:50]}...")

        meta = metadata_raw.get(code) or entry
        entry_translations: dict[str, str | None] = {"original": title}
        for lang_key, lang_name in TARGET_LANGUAGES.items():
            translated = translate_title(title, lang_name, meta)
            entry_translations[lang_key] = translated
            if translated:
                print(f"  {lang_key}: {translated[:60]}")

        if per_doc_mode:
            silver.write_json(f"{code}/translation.json", entry_translations)
        else:
            translations[code] = entry_translations
            silver.write_json("translations.json", translations)

    if not per_doc_mode:
        translated = sum(1 for t in translations.values() if t.get("en"))
        print(f"\nDone. {translated}/{len(translations)} titles translated.")


if __name__ == "__main__":
    main()
