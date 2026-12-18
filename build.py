import re
import subprocess
import sys
import tomllib
from copy import copy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict, cast

from google.protobuf.descriptor_pb2 import (
    FieldDescriptorProto,
    FileDescriptorProto,
    FileDescriptorSet,
)

ROOT = Path(__file__).resolve().parent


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


def _table(value: object, key: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise TypeError(f"Expected TOML table {key}")
    return cast(dict[str, object], value)


def _string(table: dict[str, object], key: str) -> str:
    value = table.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Invalid or missing {key}")
    return value


def _strings(table: dict[str, object], key: str) -> list[str]:
    values = table.get(key)
    if not isinstance(values, list) or not values:
        raise ValueError(f"Invalid or missing {key}")
    entries = cast(list[object], values)
    if not all(isinstance(item, str) and item.strip() for item in entries):
        raise ValueError(f"Invalid entry in {key}")
    if len(set(entries)) != len(entries):
        raise ValueError(f"Duplicate entry in {key}")
    return cast(list[str], entries)


def _catalog(data: dict[str, object]) -> Catalog:
    events: dict[str, dict[str, EventIdentity]] = {}
    for version, group in _table(data.get("events"), "events").items():
        events[version] = {}
        for name, value in _table(group, version).items():
            identity = _table(value, name)
            if identity.keys() != {"source_context", "event_type", "aggregate_type"}:
                raise ValueError(f"Invalid event identity {version}.{name}")
            events[version][name] = EventIdentity(
                source_context=_string(identity, "source_context"),
                event_type=_string(identity, "event_type"),
                aggregate_type=_string(identity, "aggregate_type"),
            )
    topics: dict[str, Topic] = {}
    for topic, value in _table(data.get("topics", {}), "topics").items():
        table = _table(value, topic)
        if table.keys() != {"key_fields", "events"}:
            raise ValueError(f"Invalid topic definition {topic}")
        topics[topic] = Topic(
            key_fields=_strings(table, "key_fields"),
            events=_strings(table, "events"),
        )
    return Catalog(version=_string(data, "version"), events=events, topics=topics)


def parse_catalog(text: str) -> Catalog:
    return _catalog(tomllib.loads(text))


def read_manifest(directory: Path) -> Manifest:
    data = tomllib.loads((directory / "events.lock").read_text())
    return Manifest(**_catalog(data), sha256=_string(data, "sha256"))


def field_contract(field: FieldDescriptorProto) -> FieldDescriptorProto:
    if field.proto3_optional:
        field = copy(field)
        field.ClearField("oneof_index")
    return field


def compile_schemas() -> bytes:
    root = ROOT / "protobuf"
    with TemporaryDirectory() as directory:
        output = Path(directory) / "events.pb"
        _ = subprocess.run(
            [
                sys.executable,
                "-m",
                "protoc",
                f"-I{root}",
                f"--descriptor_set_out={output}",
                *sorted(root.rglob("*.proto")),
            ],
            check=True,
        )
        return output.read_bytes()


def check_catalog(schemas: FileDescriptorSet, catalog: Catalog) -> None:
    if not re.fullmatch(r"\d+\.\d+\.\d+", catalog["version"]):
        raise ValueError("Invalid release version")

    declared: set[tuple[str, str]] = set()
    for schema in schemas.file:
        version = schema.name.split("/")[0]
        if (
            not re.fullmatch(r"v[1-9]\d*", version)
            or schema.package != f"discord.events.{version}"
        ):
            raise ValueError(f"Unexpected package in {schema.name}")
        for message in schema.message_type:
            if message.name.endswith("IntegrationEvent"):
                declared.add((version, message.name))

    keys: set[tuple[str, str, str]] = set()
    for version, events in catalog["events"].items():
        for name, metadata in events.items():
            if (version, name) not in declared:
                raise ValueError(f"Unknown event {version}.{name}")
            declared.remove((version, name))
            key = version, metadata["source_context"], metadata["event_type"]
            if key in keys:
                raise ValueError(f"Duplicate event key {key}")
            keys.add(key)
    if declared:
        raise ValueError(f"Missing events in catalog: {sorted(declared)}")
    check_topics(schemas, catalog)


def check_topics(schemas: FileDescriptorSet, catalog: Catalog) -> None:
    pending = {
        (schema.package.split(".")[-1], message.name): message
        for schema in schemas.file
        for message in schema.message_type
        if message.name.endswith("IntegrationEvent")
    }
    for topic, route in catalog["topics"].items():
        match = re.fullmatch(r"discord\.([a-z]+)\.[a-z-]+\.(v[1-9]\d*)", topic)
        if match is None:
            raise ValueError(f"Invalid topic {topic}")
        source, version = match.groups()
        for name in route["events"]:
            message = pending.pop((version, name), None)
            if message is None:
                raise ValueError(f"Unknown or duplicate route for {version}.{name}")
            identity = catalog["events"][version][name]
            if identity["source_context"].lower() != source:
                raise ValueError(f"Unexpected source for {topic}.{name}")
            fields = {
                field.name
                for field in message.field
                if field.type == FieldDescriptorProto.TYPE_STRING
                and field.label != FieldDescriptorProto.LABEL_REPEATED
            }
            if not fields.issuperset(route["key_fields"]):
                raise ValueError(f"Invalid partition key for {topic}.{name}")
    if pending:
        raise ValueError(f"Missing routes for {sorted(pending)}")


def check_schema(previous: FileDescriptorProto, current: FileDescriptorProto) -> None:
    if previous.package != current.package:
        raise ValueError(f"Changed package in {previous.name}")

    for index, message in enumerate(previous.message_type):
        if (
            index >= len(current.message_type)
            or current.message_type[index].name != message.name
        ):
            raise ValueError(f"Changed message index for {message.name}")
        updated = current.message_type[index]
        fields = {field.number: field for field in updated.field}
        for field in message.field:
            replacement = fields.get(field.number)
            if replacement is not None and field_contract(
                replacement
            ) == field_contract(field):
                continue
            if (
                replacement is None
                and field.name in updated.reserved_name
                and any(
                    span.start <= field.number < span.end
                    for span in updated.reserved_range
                )
            ):
                continue
            raise ValueError(f"Changed field {message.name}.{field.name}")
        if not (
            set(message.reserved_name) <= set(updated.reserved_name)
            and all(span in updated.reserved_range for span in message.reserved_range)
        ):
            raise ValueError(f"Removed reservation in {message.name}")


def check_update(previous: Path, data: bytes, manifest: Manifest) -> None:
    old = read_manifest(previous)
    old_data = (previous / "events.pb").read_bytes()
    if sha256(old_data).hexdigest() != old["sha256"]:
        raise ValueError("Invalid previous descriptor checksum")
    if sha256(data).hexdigest() != manifest["sha256"]:
        raise ValueError("Invalid descriptor checksum")
    if old == manifest:
        return

    if tuple(map(int, manifest["version"].split("."))) <= tuple(
        map(int, old["version"].split("."))
    ):
        raise ValueError("Changed contracts require a newer release")

    schemas = {s.name: s for s in FileDescriptorSet.FromString(data).file}
    for schema in FileDescriptorSet.FromString(old_data).file:
        if schema.name not in schemas:
            raise ValueError(f"Removed schema {schema.name}")
        check_schema(schema, schemas[schema.name])

    for version, events in old["events"].items():
        for name, identity in events.items():
            if manifest["events"].get(version, {}).get(name) != identity:
                raise ValueError(f"Changed event identity {version}.{name}")

    for topic, route in old["topics"].items():
        updated = manifest["topics"].get(topic)
        if (
            updated is None
            or updated["key_fields"] != route["key_fields"]
            or not set(route["events"]).issubset(updated["events"])
        ):
            raise ValueError(f"Changed Kafka route for {topic}")


def build(previous: Path | None, *, output: Path = ROOT / "dist") -> None:
    data = compile_schemas()
    text = (ROOT / "events.toml").read_text()
    catalog = parse_catalog(text)
    check_catalog(FileDescriptorSet.FromString(data), catalog)
    checksum = sha256(data).hexdigest()
    if previous is not None:
        check_update(previous, data, Manifest(**catalog, sha256=checksum))

    output.mkdir(exist_ok=True)
    _ = (output / "events.pb").write_bytes(data)
    _ = (output / "events.lock").write_text(f'sha256 = "{checksum}"\n{text}')


if __name__ == "__main__":
    build(Path(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1] else None)
