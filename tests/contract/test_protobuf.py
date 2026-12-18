import pytest
from google.protobuf.descriptor_pb2 import (
    DescriptorProto,
    FieldDescriptorProto,
    FileDescriptorSet,
)

from src.build import ContractBuilder
from src.types import Catalog


@pytest.fixture
def catalog(builder: ContractBuilder) -> Catalog:
    return builder.parse_catalog((builder.source / "events.toml").read_text())


def metadata(message: DescriptorProto) -> dict[int, FieldDescriptorProto]:
    return {
        field.number: ContractBuilder.field_contract(field)
        for field in message.field
        if field.number <= 8
    }


def test_v1_event_metadata(schemas: FileDescriptorSet) -> None:
    events = {
        message.name: metadata(message)
        for schema in schemas.file
        if schema.package == "discord.events.v1"
        for message in schema.message_type
        if message.name.endswith("IntegrationEvent")
    }
    expected = events["MediaStagedIntegrationEvent"]
    assert set(expected) == set(range(1, 9))
    for name, fields in events.items():
        assert fields == expected, name


def test_missing_event(
    builder: ContractBuilder, schemas: FileDescriptorSet, catalog: Catalog
) -> None:
    del catalog["events"]["v1"]["MediaStagedIntegrationEvent"]
    with pytest.raises(ValueError, match="Missing events"):
        builder.check_catalog(schemas, catalog)


def test_duplicate_identity(
    builder: ContractBuilder, schemas: FileDescriptorSet, catalog: Catalog
) -> None:
    events = catalog["events"]["v1"]
    events["MediaStoredIntegrationEvent"] = events["MediaStagedIntegrationEvent"]
    with pytest.raises(ValueError, match="Duplicate event key"):
        builder.check_catalog(schemas, catalog)


def test_message_observation(schemas: FileDescriptorSet, catalog: Catalog) -> None:
    schema = next(file for file in schemas.file if file.name == "v1/observation.proto")
    messages = {message.name: message for message in schema.message_type}
    event = messages["MessageObservedIntegrationEvent"]
    assert catalog["events"]["v1"][event.name] == {
        "source_context": "Collector",
        "event_type": "message.observed",
        "aggregate_type": "DiscordObservation",
    }
    fields = {field.name: field for field in event.field}
    for name in ("guild_id", "channel_id", "message_id", "author_id", "webhook_id"):
        assert fields[name].type == FieldDescriptorProto.TYPE_STRING
        assert fields[name].proto3_optional
    content = {field.name: field for field in messages["ObservedContent"].field}
    assert content["text"].proto3_optional
    assert content["media"].type_name == ".discord.events.v1.ObservedMediaList"
    assert {field.name for field in messages["ObservedMedia"].field} == {
        "media_id",
        "kind",
        "source",
        "filename",
        "content_type",
    }


@pytest.mark.parametrize(
    ("name", "event_type", "specific_fields"),
    [
        (
            "MessageUpdateObservedIntegrationEvent",
            "message.updated",
            {"message_id", "edited_at", "author_id", "content"},
        ),
        ("MessageDeletionObservedIntegrationEvent", "message.deleted", {"message_id"}),
        (
            "MessagesBulkDeletionObservedIntegrationEvent",
            "messages.bulk_deleted",
            {"message_ids"},
        ),
    ],
)
def test_gateway_message_observation(
    schemas: FileDescriptorSet,
    catalog: Catalog,
    name: str,
    event_type: str,
    specific_fields: set[str],
) -> None:
    schema = next(file for file in schemas.file if file.name == "v1/observation.proto")
    messages = {message.name: message for message in schema.message_type}
    assert catalog["events"]["v1"][name] == {
        "source_context": "Collector",
        "event_type": event_type,
        "aggregate_type": "DiscordObservation",
    }
    fields = {field.name: field for field in messages[name].field}
    common = messages["MessageObservedIntegrationEvent"].field[:13]
    assert [fields[field.name] for field in common] == list(common)
    assert fields.keys() - {field.name for field in common} == specific_fields
    if "message_ids" in fields:
        assert fields["message_ids"].label == FieldDescriptorProto.LABEL_REPEATED
        assert fields["message_ids"].type == FieldDescriptorProto.TYPE_STRING


@pytest.mark.parametrize(
    ("name", "event_type", "specific_fields"),
    [
        (
            "ReactionAdditionObservedIntegrationEvent",
            "reaction.added",
            {"reaction", "message_author_id"},
        ),
        ("ReactionRemovalObservedIntegrationEvent", "reaction.removed", {"reaction"}),
        ("ReactionClearObservedIntegrationEvent", "reaction.cleared", set[str]()),
        (
            "EmojiReactionClearObservedIntegrationEvent",
            "reaction.emoji_cleared",
            {"emoji_key"},
        ),
        (
            "ReactionSnapshotObservedIntegrationEvent",
            "reaction.snapshot",
            {"reactions", "complete"},
        ),
    ],
)
def test_reaction_observations(
    schemas: FileDescriptorSet,
    catalog: Catalog,
    name: str,
    event_type: str,
    specific_fields: set[str],
) -> None:
    messages = {
        message.name: message
        for schema in schemas.file
        for message in schema.message_type
    }
    fields = {field.name: field for field in messages[name].field}
    common = messages["MessageObservedIntegrationEvent"].field[:14]
    assert [fields[field.name] for field in common] == list(common)
    assert fields.keys() - {field.name for field in common} == specific_fields
    assert catalog["events"]["v1"][name] == {
        "source_context": "Collector",
        "event_type": event_type,
        "aggregate_type": "DiscordObservation",
    }
    if "complete" in fields:
        assert fields["complete"].proto3_optional
        assert fields["reactions"].label == FieldDescriptorProto.LABEL_REPEATED


@pytest.mark.parametrize(
    ("name", "event_type", "specific_fields"),
    [
        (
            "VoiceStateObservedIntegrationEvent",
            "voice.state_observed",
            ("user_id", "connected", "channel_id", "flags"),
        ),
        (
            "VoiceObservationInterruptedIntegrationEvent",
            "voice.observation_interrupted",
            ("user_id",),
        ),
        (
            "StageInstanceObservedIntegrationEvent",
            "stage.instance_observed",
            ("channel_id", "stage_instance_id", "topic"),
        ),
        (
            "StageUpdateObservedIntegrationEvent",
            "stage.updated",
            ("channel_id", "stage_instance_id", "topic"),
        ),
        (
            "StageDeletionObservedIntegrationEvent",
            "stage.deleted",
            ("channel_id", "stage_instance_id"),
        ),
    ],
)
def test_voice_and_stage_observations(
    schemas: FileDescriptorSet,
    catalog: Catalog,
    name: str,
    event_type: str,
    specific_fields: tuple[str, ...],
) -> None:
    messages = {
        message.name: message
        for schema in schemas.file
        for message in schema.message_type
    }
    fields = messages[name].field
    assert list(fields[:12]) == list(
        messages["MessageObservedIntegrationEvent"].field[:12]
    )
    assert [(field.number, field.name) for field in fields[12:]] == list(
        enumerate(specific_fields, 13)
    )
    assert catalog["events"]["v1"][name] == {
        "source_context": "Collector",
        "event_type": event_type,
        "aggregate_type": "DiscordObservation",
    }
    if "connected" in specific_fields:
        assert (
            fields[13].proto3_optional
            and fields[13].type == FieldDescriptorProto.TYPE_BOOL
        )
        assert fields[15].type_name == ".discord.events.v1.ObservedVoiceFlags"
        assert list(messages["ObservedVoiceFlags"].field) == list(
            messages["VoiceFlags"].field
        )


@pytest.mark.parametrize("field", ["message_id", "message_ids", "event_version"])
def test_invalid_key_fields(
    builder: ContractBuilder,
    schemas: FileDescriptorSet,
    catalog: Catalog,
    field: str,
) -> None:
    catalog["topics"]["discord.collector.messages.v1"]["key_fields"] = [field]
    with pytest.raises(ValueError, match="Invalid partition key"):
        builder.check_catalog(schemas, catalog)


def test_missing_route(
    builder: ContractBuilder, schemas: FileDescriptorSet, catalog: Catalog
) -> None:
    del catalog["topics"]["discord.collector.voice.v1"]
    with pytest.raises(ValueError, match="Missing routes"):
        builder.check_catalog(schemas, catalog)


def test_duplicate_route(
    builder: ContractBuilder, schemas: FileDescriptorSet, catalog: Catalog
) -> None:
    catalog["topics"]["discord.collector.voice.v1"]["events"].append(
        "MessageObservedIntegrationEvent"
    )
    with pytest.raises(ValueError, match="duplicate route"):
        builder.check_catalog(schemas, catalog)


def test_wrong_topic_owner(
    builder: ContractBuilder, schemas: FileDescriptorSet, catalog: Catalog
) -> None:
    topics = catalog["topics"]
    topics["discord.analytics.voice.v1"] = topics.pop("discord.collector.voice.v1")
    with pytest.raises(ValueError, match="Unexpected source"):
        builder.check_catalog(schemas, catalog)
