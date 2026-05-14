from typing import Literal

from pydantic import BaseModel, Field


class GoldLocalizedCatalog(BaseModel):
    id: str
    title: dict[Literal["pt", "en", "es", "fr"], str | None]
    description: dict[Literal["pt", "en", "es", "fr"], str | None]
    author: str | None = None


class GoldUniversalMetadata(BaseModel):
    id: str
    document_hash: str
    cover_path: str | None = None
    accesses: int | None = Field(default=None, ge=0)
    size_bytes: int | None = None
    category: str | None = None
    language: str | None = None
    year: str | None = None
