import os

from openai import OpenAI

from data_foundry.config import LLM_API_KEY, LLM_BASE_URL, LLM_MODEL
from data_foundry.storage import get_storage_client

TARGET_LANGUAGES = {"en": "English", "es": "Spanish", "fr": "French"}


def translate_text(text: str, target_lang: str) -> str | None:
    client = OpenAI(base_url=LLM_BASE_URL, api_key=LLM_API_KEY)
    prompt = (
        f"Translate the following Portuguese text to {target_lang}. "
        f"Return ONLY the translated text, nothing else.\n\n"
        f"{text}"
    )
    try:
        resp = client.chat.completions.create(
            model=LLM_MODEL,
            messages=[{"role": "user", "content": prompt}],
            timeout=60,
        )
        return resp.choices[0].message.content.strip()
    except Exception as e:
        print(f"  LLM error: {e}")
    return None


def _get_codes_to_process(silver) -> list[str]:
    env_codes = os.getenv("DOCUMENT_CODES", "").strip()
    if env_codes:
        return [c.strip() for c in env_codes.split(",") if c.strip()]
    if not silver.exists("descriptions.json"):
        return []
    descriptions = silver.read_json("descriptions.json")
    return [code for code, data in descriptions.items() if data.get("description")]


def main() -> None:
    silver = get_storage_client("silver")

    codes = _get_codes_to_process(silver)
    per_doc_mode = len(codes) == 1
    print(f"Translating {len(codes)} description(s) to {', '.join(TARGET_LANGUAGES.values())} | model={LLM_MODEL}")

    if not codes:
        print("No descriptions to translate. Run s03_describe first.")
        return

    # Batch mode: load shared desc_translations for skip-checking
    desc_translations: dict = {}
    if not per_doc_mode and silver.exists("desc_translations.json"):
        desc_translations = silver.read_json("desc_translations.json")

    for i, code in enumerate(codes):
        if not per_doc_mode and code in desc_translations:
            print(f"[{i + 1}/{len(codes)}] {code} — already translated, skipping")
            continue

        if per_doc_mode:
            desc_key = f"{code}/description.json"
            desc_data = silver.read_json(desc_key) if silver.exists(desc_key) else {}
        else:
            descriptions = silver.read_json("descriptions.json")
            desc_data = descriptions.get(code, {})

        description = desc_data.get("description")
        if not description:
            print(f"[{i + 1}/{len(codes)}] {code} — no description, skipping")
            continue

        title = desc_data.get("title", code)
        print(f"[{i + 1}/{len(codes)}] {title[:50]}...")

        entry_translations: dict[str, str | None] = {"original": description}
        for lang_key, lang_name in TARGET_LANGUAGES.items():
            translated = translate_text(description, lang_name)
            entry_translations[lang_key] = translated
            if translated:
                print(f"  {lang_key}: {translated[:60]}")

        if per_doc_mode:
            silver.write_json(f"{code}/desc_translation.json", entry_translations)
        else:
            desc_translations[code] = entry_translations
            silver.write_json("desc_translations.json", desc_translations)

    if not per_doc_mode:
        translated = sum(1 for t in desc_translations.values() if t.get("en"))
        print(f"\nDone. {translated}/{len(desc_translations)} descriptions translated.")


if __name__ == "__main__":
    main()
