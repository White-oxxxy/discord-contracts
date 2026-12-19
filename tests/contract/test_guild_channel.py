from google.protobuf.descriptor_pb2 import FieldDescriptorProto, FileDescriptorSet

from src.types import Manifest


def test_guild_channel_route(manifest: Manifest) -> None:
    events = {
        "GuildChannelSnapshotIntegrationEvent": "guild.channel.snapshot",
        "GuildChannelDeletedIntegrationEvent": "guild.channel.deleted",
    }
    route = manifest["topics"]["discord.guilddirectory.channels.v1"]
    assert route["key_fields"] == ["guild_id", "channel_id"]
    assert set(route["events"]) == events.keys()
    for name, event_type in events.items():
        assert manifest["events"]["v1"][name] == {
            "source_context": "GuildDirectory",
            "aggregate_type": "GuildChannel",
            "event_type": event_type,
        }


def test_guild_channel_schema(schemas: FileDescriptorSet) -> None:
    schema = next(
        file for file in schemas.file if file.name == "v1/guild_channel.proto"
    )
    snapshot, deleted = schema.message_type[:2]
    assert snapshot.name == "GuildChannelSnapshotIntegrationEvent"
    assert deleted.name == "GuildChannelDeletedIntegrationEvent"
    assert list(snapshot.field[:11]) == list(deleted.field[:11])
    assert [(field.number, field.name) for field in snapshot.field[8:]] == [
        (9, "guild_id"),
        (10, "channel_id"),
        (11, "valid_from"),
        (12, "channel_type"),
        (13, "parent_id"),
        (14, "name"),
        (15, "archived"),
        (16, "channel_created_at"),
    ]
    fields = {field.name: field for field in snapshot.field}
    for name in ("guild_id", "channel_id", "parent_id", "name"):
        assert fields[name].type == FieldDescriptorProto.TYPE_STRING
        assert fields[name].proto3_optional
    for name in ("valid_from", "channel_created_at"):
        assert fields[name].type_name == ".google.protobuf.Timestamp"
    assert fields["channel_type"].type == FieldDescriptorProto.TYPE_UINT32
    assert fields["channel_type"].proto3_optional
    assert fields["archived"].type == FieldDescriptorProto.TYPE_BOOL
    assert fields["archived"].proto3_optional
