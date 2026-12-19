import pytest
from google.protobuf.descriptor_pb2 import FieldDescriptorProto, FileDescriptorSet

from src.types import Manifest


@pytest.mark.parametrize(
    ("topic", "key", "events"),
    [
        (
            "profiles",
            ["user_id"],
            {
                "DiscordProfileSnapshot": (
                    "DiscordProfile",
                    "discord.profile.snapshot",
                ),
            },
        ),
        (
            "members",
            ["guild_id"],
            {
                "GuildHistoryCoverageChanged": (
                    "GuildHistoryCoverage",
                    "guild.history.coverage_changed",
                ),
                "GuildMembershipRecorded": ("GuildMember", "guild.membership.recorded"),
                "GuildMemberRoleRecorded": (
                    "GuildMember",
                    "guild.member_role.recorded",
                ),
                "GuildMemberSnapshot": ("GuildMember", "guild.member.snapshot"),
                "GuildMembershipEnded": ("GuildMember", "guild.membership.ended"),
                "GuildMemberSyncStarted": (
                    "GuildMemberSync",
                    "guild.member_sync.started",
                ),
                "GuildMemberSyncCompleted": (
                    "GuildMemberSync",
                    "guild.member_sync.completed",
                ),
                "GuildMemberSyncFailed": (
                    "GuildMemberSync",
                    "guild.member_sync.failed",
                ),
            },
        ),
        (
            "roles",
            ["guild_id", "role_id"],
            {
                "GuildRoleSnapshot": ("GuildRole", "guild.role.snapshot"),
                "GuildRoleDeleted": ("GuildRole", "guild.role.deleted"),
            },
        ),
    ],
)
def test_directory_routes(
    manifest: Manifest,
    topic: str,
    key: list[str],
    events: dict[str, tuple[str, str]],
) -> None:
    route = manifest["topics"][f"discord.guilddirectory.{topic}.v1"]
    assert route["key_fields"] == key
    assert set(route["events"]) == {f"{name}IntegrationEvent" for name in events}
    for name, (aggregate, event_type) in events.items():
        assert manifest["events"]["v1"][f"{name}IntegrationEvent"] == {
            "source_context": "GuildDirectory",
            "event_type": event_type,
            "aggregate_type": aggregate,
        }


@pytest.mark.parametrize(
    ("name", "payload"),
    [
        (
            "DiscordProfileSnapshot",
            "user_id valid_from username global_name avatar_hash is_bot banner_hash",
        ),
        (
            "GuildMemberSnapshot",
            "guild_id user_id membership_id valid_from joined_at nickname avatar_hash banner_hash roles sync_id",
        ),
        (
            "GuildMembershipEnded",
            "guild_id user_id membership_id end_observed_at left_at end_reason sync_id",
        ),
        ("GuildMemberSyncStarted", "guild_id started_at"),
        ("GuildMemberSyncCompleted", "guild_id finished_at member_count"),
        ("GuildMemberSyncFailed", "guild_id finished_at failure_code"),
        ("GuildRoleSnapshot", "guild_id role_id valid_from name position"),
        ("GuildRoleDeleted", "guild_id role_id valid_from"),
    ],
)
def test_directory_payload(schemas: FileDescriptorSet, name: str, payload: str) -> None:
    event = next(
        message
        for schema in schemas.file
        for message in schema.message_type
        if message.name == f"{name}IntegrationEvent"
    )
    fields = {field.number: field for field in event.field if field.number > 8}
    assert {number: field.name for number, field in fields.items()} == dict(
        enumerate(payload.split(), 9)
    )
    for field in fields.values():
        if field.name.endswith("_at") or field.name == "valid_from":
            assert field.type_name == ".google.protobuf.Timestamp"
        elif field.name == "roles":
            assert field.type_name == ".discord.events.v1.GuildMemberRoles"
        else:
            assert field.proto3_optional
            if field.name in ("member_count", "position"):
                assert field.type == FieldDescriptorProto.TYPE_UINT32
            elif field.name == "is_bot":
                assert field.type == FieldDescriptorProto.TYPE_BOOL
            else:
                assert field.type == FieldDescriptorProto.TYPE_STRING


def test_role_ids(schemas: FileDescriptorSet) -> None:
    roles = next(
        message
        for schema in schemas.file
        for message in schema.message_type
        if message.name == "GuildMemberRoles"
    )
    field = roles.field[0]
    assert (field.number, field.name) == (1, "role_ids")
    assert field.type == FieldDescriptorProto.TYPE_STRING
    assert field.label == FieldDescriptorProto.LABEL_REPEATED
