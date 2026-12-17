import pytest
from google.protobuf.descriptor_pb2 import (
    DescriptorProto,
    FieldDescriptorProto,
    FileDescriptorSet,
)

from build import ROOT, Catalog, check_catalog, field_contract, parse_catalog


@pytest.fixture
def catalog() -> Catalog:
    return parse_catalog((ROOT / "events.toml").read_text())


def metadata(message: DescriptorProto) -> dict[int, FieldDescriptorProto]:
    return {
        field.number: field_contract(field)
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


def test_missing_event(schemas: FileDescriptorSet, catalog: Catalog) -> None:
    del catalog["events"]["v1"]["MediaStagedIntegrationEvent"]
    with pytest.raises(ValueError, match="Missing events"):
        check_catalog(schemas, catalog)


def test_duplicate_identity(schemas: FileDescriptorSet, catalog: Catalog) -> None:
    events = catalog["events"]["v1"]
    events["MediaStoredIntegrationEvent"] = events["MediaStagedIntegrationEvent"]
    with pytest.raises(ValueError, match="Duplicate event key"):
        check_catalog(schemas, catalog)
