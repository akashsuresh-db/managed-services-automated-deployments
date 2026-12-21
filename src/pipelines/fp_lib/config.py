"""Reads the per-client pipeline configuration injected by resources/generator.py."""
from __future__ import annotations

import json
from dataclasses import dataclass


@dataclass(frozen=True)
class ClientContext:
    client_id: str
    client_name: str
    source_type: str
    ingestion: str
    landing_path: str
    landing_format: str
    reader_options: dict
    entities: tuple[str, ...]
    custom_entities: tuple[str, ...]
    currency: str
    mapping: dict

    def landing(self, entity: str) -> str:
        return f"{self.landing_path}/{self.source_type}/{entity}"


def _csv(v: str) -> tuple[str, ...]:
    return tuple(x for x in (v or "").split(",") if x)


def ctx(spark) -> ClientContext:
    g = lambda k, d="": spark.conf.get(f"fp.{k}", d)  # noqa: E731
    return ClientContext(
        client_id=g("client_id"),
        client_name=g("client_name"),
        source_type=g("source_type"),
        ingestion=g("ingestion", "external"),
        landing_path=g("landing_path"),
        landing_format=g("landing_format"),
        reader_options=json.loads(g("reader_options", "{}")),
        entities=_csv(g("entities")),
        custom_entities=_csv(g("custom_entities")),
        currency=g("currency", "USD"),
        mapping=json.loads(g("mapping", "{}")),
    )
