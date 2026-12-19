import pytest
from google.protobuf.descriptor_pb2 import (
    DescriptorProto,
    FieldDescriptorProto,
    FileDescriptorSet,
)

from src.types import Manifest


@pytest.fixture
def messages(schemas: FileDescriptorSet) -> dict[str, DescriptorProto]:
    return {
        entry.name: entry for schema in schemas.file for entry in schema.message_type
    }


@pytest.mark.parametrize(
    ("name", "event_type", "specific"),
    [
        (
            "GuildMemberObserved",
            "guild.member.observed",
            "user_id action joined_at roles discord_profile member_profile",
        ),
        ("GuildRoleObserved", "guild.role.observed", "role_id action name position"),
        (
            "GuildMemberAuditObserved",
            "guild.member_audit.observed",
            "user_id audit_entry_id audit_created_at action added_role_ids removed_role_ids",
        ),
        (
            "GuildDirectorySyncObserved",
            "guild.directory_sync.observed",
            "scope status item_count failure_code",
        ),
    ],
)
def test_directory_observations(
    messages: dict[str, DescriptorProto],
    manifest: Manifest,
    name: str,
    event_type: str,
    specific: str,
) -> None:
    contract = f"{name}IntegrationEvent"
    route = manifest["topics"]["discord.collector.directory.v1"]
    assert route["key_fields"] == ["guild_id"]
    assert contract in route["events"]
    assert manifest["events"]["v1"][contract] == {
        "source_context": "Collector",
        "event_type": event_type,
        "aggregate_type": "DiscordObservation",
    }
    prefix = "observation_id source observed_at guild_id source_key delivery stream_position sync_id"
    fields = messages[contract].field[8:]
    assert [(field.number, field.name) for field in fields] == list(
        enumerate(f"{prefix} {specific}".split(), 9)
    )
    assert fields[6].type == FieldDescriptorProto.TYPE_UINT64


@pytest.mark.parametrize(
    ("field", "name", "names", "nullable"),
    [
        (
            "discord_profile",
            "ObservedDiscordProfile",
            "username global_name avatar_hash banner_hash is_bot occurred_at",
            {"global_name", "avatar_hash", "banner_hash"},
        ),
        (
            "member_profile",
            "ObservedMemberProfile",
            "nickname avatar_hash banner_hash occurred_at",
            {"nickname", "avatar_hash", "banner_hash"},
        ),
    ],
)
def test_observed_profiles(
    messages: dict[str, DescriptorProto],
    field: str,
    name: str,
    names: str,
    nullable: set[str],
) -> None:
    event = messages["GuildMemberObservedIntegrationEvent"]
    profile = next(item for item in event.field if item.name == field)

    assert profile.type_name == f".discord.events.v1.{name}"

    fields = {item.name: item for item in messages[name].field}

    assert [(item.number, item.name) for item in fields.values()] == list(
        enumerate(names.split(), 1)
    )
    assert fields["occurred_at"].type_name == ".google.protobuf.Timestamp"

    for key in nullable:
        assert fields[key].type_name == ".discord.events.v1.ObservedProfileText"

    if "username" in fields:
        assert fields["username"].proto3_optional
        assert fields["username"].type == FieldDescriptorProto.TYPE_STRING
        assert fields["is_bot"].proto3_optional
        assert fields["is_bot"].type == FieldDescriptorProto.TYPE_BOOL


def test_nullable_profile_text(messages: dict[str, DescriptorProto]) -> None:
    (value,) = messages["ObservedProfileText"].field

    assert (value.number, value.name) == (1, "value")
    assert value.type == FieldDescriptorProto.TYPE_STRING
    assert value.proto3_optional


def test_history_revisions(messages: dict[str, DescriptorProto]) -> None:
    member = messages["GuildMembershipRecordedIntegrationEvent"]
    role = messages["GuildMemberRoleRecordedIntegrationEvent"]
    assert list(member.field) == list(role.field[:-1])
    assert (role.field[-1].number, role.field[-1].name) == (25, "role_id")
    fields = {field.name: field for field in member.field[8:]}
    assert (
        list(fields)
        == (
            "guild_id user_id membership_id fact_id revision stream_position observation_id "
            "supporting_observation_ids source delivery observed_at occurred_at "
            "last_confirmed_at first_conflicting_at retracted action"
        ).split()
    )
    assert fields["revision"].type == FieldDescriptorProto.TYPE_UINT32
    assert fields["stream_position"].type == FieldDescriptorProto.TYPE_UINT64
    assert (
        fields["supporting_observation_ids"].label
        == FieldDescriptorProto.LABEL_REPEATED
    )
    for name in (
        "occurred_at",
        "observed_at",
        "last_confirmed_at",
        "first_conflicting_at",
    ):
        assert fields[name].type_name == ".google.protobuf.Timestamp"


def test_coverage(messages: dict[str, DescriptorProto], manifest: Manifest) -> None:
    collector = "CollectionCoverageChangedIntegrationEvent"
    directory = "GuildHistoryCoverageChangedIntegrationEvent"
    assert manifest["topics"]["discord.collector.coverage.v1"] == {
        "key_fields": ["guild_id"],
        "events": [collector],
    }
    assert manifest["events"]["v1"][collector] == {
        "source_context": "Collector",
        "event_type": "collection.coverage.changed",
        "aggregate_type": "CollectionCoverage",
    }
    assert list(messages[collector].field) == list(messages[directory].field)
    assert [field.name for field in messages[collector].field[8:]] == [
        "guild_id",
        "activity_family",
        "stream_position",
        "tracking_started_at",
        "checked_through_at",
        "gap",
    ]
    assert messages[collector].field[-1].type_name == ".discord.events.v1.HistoryGap"
    remaining = messages["HistoryGap"].field[-1]
    assert remaining.name == "remaining"
    assert remaining.label == FieldDescriptorProto.LABEL_REPEATED
    assert remaining.type_name == ".discord.events.v1.HistoryGapInterval"
