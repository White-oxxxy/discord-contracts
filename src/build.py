import re
import subprocess
import sys
import tomllib
from copy import copy
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

from google.protobuf.descriptor_pb2 import (
    FieldDescriptorProto,
    FileDescriptorProto,
    FileDescriptorSet,
)

from src.types import Catalog, EventIdentity, Manifest, Topic


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ContractBuilder:
    root: Path = Path(__file__).resolve().parents[1]

    @property
    def source(self) -> Path:
        return self.root / "src"

    def build(
        self, previous: Path | None = None, *, output: Path | None = None
    ) -> None:
        data = self._compile_schemas()
        text = (self.source / "events.toml").read_text()
        catalog = self.parse_catalog(text)
        self.check_catalog(FileDescriptorSet.FromString(data), catalog)
        checksum = sha256(data).hexdigest()
        if previous is not None:
            self.check_update(previous, data, Manifest(**catalog, sha256=checksum))

        if output is None:
            output = self.root / "dist"
        output.mkdir(exist_ok=True)
        _ = (output / "events.pb").write_bytes(data)
        _ = (output / "events.lock").write_text(f'sha256 = "{checksum}"\n{text}')

    def _compile_schemas(self) -> bytes:
        root = self.source / "protobuf"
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

    def parse_catalog(self, text: str) -> Catalog:
        return self._catalog(tomllib.loads(text))

    def read_manifest(self, directory: Path) -> Manifest:
        return self.parse_manifest((directory / "events.lock").read_bytes())

    def parse_manifest(self, content: bytes) -> Manifest:
        data = tomllib.loads(content.decode("utf-8"))
        return Manifest(**self._catalog(data), sha256=self._string(data, "sha256"))

    def _catalog(self, data: dict[str, object]) -> Catalog:
        events: dict[str, dict[str, EventIdentity]] = {}
        for version, group in self._table(data.get("events"), "events").items():
            events[version] = {}
            for name, value in self._table(group, version).items():
                identity = self._table(value, name)
                if identity.keys() != {
                    "source_context",
                    "event_type",
                    "aggregate_type",
                }:
                    raise ValueError(f"Invalid event identity {version}.{name}")
                events[version][name] = EventIdentity(
                    source_context=self._string(identity, "source_context"),
                    event_type=self._string(identity, "event_type"),
                    aggregate_type=self._string(identity, "aggregate_type"),
                )
        topics: dict[str, Topic] = {}
        for topic, value in self._table(data.get("topics", {}), "topics").items():
            table = self._table(value, topic)
            if table.keys() != {"key_fields", "events"}:
                raise ValueError(f"Invalid topic definition {topic}")
            topics[topic] = Topic(
                key_fields=self._strings(table, "key_fields"),
                events=self._strings(table, "events"),
            )
        return Catalog(
            version=self._string(data, "version"), events=events, topics=topics
        )

    @staticmethod
    def _table(value: object, key: str) -> dict[str, object]:
        if not isinstance(value, dict):
            raise TypeError(f"Expected TOML table {key}")
        return cast(dict[str, object], value)

    @staticmethod
    def _string(table: dict[str, object], key: str) -> str:
        value = table.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Invalid or missing {key}")
        return value

    @staticmethod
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

    def check_catalog(self, schemas: FileDescriptorSet, catalog: Catalog) -> None:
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
        self._check_topics(schemas, catalog)

    @staticmethod
    def _check_topics(schemas: FileDescriptorSet, catalog: Catalog) -> None:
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

    def check_update(self, previous: Path, data: bytes, manifest: Manifest) -> None:
        old = self.read_manifest(previous)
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
            self.check_schema(schema, schemas[schema.name])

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

    def check_schema(
        self, previous: FileDescriptorProto, current: FileDescriptorProto
    ) -> None:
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
                if replacement is not None and self.field_contract(
                    replacement
                ) == self.field_contract(field):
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
                and all(
                    span in updated.reserved_range for span in message.reserved_range
                )
            ):
                raise ValueError(f"Removed reservation in {message.name}")

    @staticmethod
    def field_contract(field: FieldDescriptorProto) -> FieldDescriptorProto:
        if field.proto3_optional:
            field = copy(field)
            field.ClearField("oneof_index")
        return field


if __name__ == "__main__":
    previous = Path(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1] else None
    ContractBuilder().build(previous)
