from typing import TypedDict


class EventIdentity(TypedDict):
    source_context: str
    event_type: str
    aggregate_type: str


class Topic(TypedDict):
    key_fields: list[str]
    events: list[str]


class Catalog(TypedDict):
    version: str
    events: dict[str, dict[str, EventIdentity]]
    topics: dict[str, Topic]


class Manifest(Catalog):
    sha256: str
