from hashlib import sha256
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock, Mock

import pytest
from confluent_kafka.schema_registry import (
    AsyncSchemaRegistryClient,
    Schema,
    topic_record_subject_name_strategy,
)
from confluent_kafka.schema_registry.protobuf import AsyncProtobufSerializerBuilder
from confluent_kafka.serialization import MessageField, SerializationContext
from google.protobuf import timestamp_pb2
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.message import Message
from google.protobuf.message_factory import GetMessageClass

from src.registry.planner import SchemaRegistrationPlanner
from src.types import Manifest
from tests.factories.registry import GUILD_TOPICS, snapshot_for, topology_for


@pytest.mark.parametrize(
    ("guild_only", "suffix"), [(True, ""), (True, ".g2"), (False, "")]
)
async def test_serializer_agrees_with_plan(
    release: Path,
    schemas: FileDescriptorSet,
    manifest: Manifest,
    guild_only: bool,
    suffix: str,
) -> None:
    topics = GUILD_TOPICS if guild_only else tuple(manifest["topics"])
    topology = topology_for(topics, suffix=suffix)
    plan = SchemaRegistrationPlanner().plan(
        release,
        lock_sha256=sha256((release / "events.lock").read_bytes()).hexdigest(),
        required=set(topics),
        topology=topology,
        snapshot=snapshot_for(topology),
    )
    assert plan.descriptor_sha256 == manifest["sha256"]
    assert plan.version == manifest["version"]
    assert plan.cluster_id == topology.cluster_id
    if guild_only:
        assert len(plan.registrations) == 18
        assert len({item.file_name for item in plan.registrations}) == 8
    else:
        assert len(plan.registrations) == sum(
            len(group) for group in manifest["events"].values()
        )

    pool = DescriptorPool()
    pool.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
    for schema in schemas.file:
        pool.Add(schema)

    registrations = {item.message_name: item for item in plan.registrations}
    for binding in topology.bindings:
        context = SerializationContext(binding.physical_name, MessageField.VALUE)
        for event in manifest["topics"][binding.logical_name]["events"]:
            version = binding.logical_name.rsplit(".", 1)[1]
            name = f"discord.events.{version}.{event}"
            item = registrations[name]
            descriptor = pool.FindMessageTypeByName(name)
            message = GetMessageClass(descriptor)
            assert item.binding == binding
            assert item.file_name == descriptor.file.name
            assert item.imports == tuple(
                dep.name for dep in descriptor.file.dependencies
            )

            registry = Mock(spec=AsyncSchemaRegistryClient)
            lookup = AsyncMock(return_value=Mock(schema_id=1, guid=None))
            registry.lookup_schema = lookup
            builder = AsyncProtobufSerializerBuilder(
                schema_registry_client=registry,
                message_type=cast(Message, message),
                serializer_config={
                    "subject.name.strategy": topic_record_subject_name_strategy,
                    "auto.register.schemas": False,
                },
            )
            serializer, _ = await builder.build({}, is_key=False)
            wire = await serializer(message(), context)

            lookup.assert_awaited_once_with(
                item.subject,
                Schema(item.schema_base64, schema_type="PROTOBUF"),
                normalize_schemas=False,
            )
            index = item.message_index
            encoded_index = bytes([2, index * 2]) if index else b"\x00"
            assert wire == b"\x00\x00\x00\x00\x01" + encoded_index
