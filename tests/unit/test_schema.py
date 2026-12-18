from copy import deepcopy

import pytest
from google.protobuf.descriptor_pb2 import FieldDescriptorProto, FileDescriptorProto

from src.build import ContractBuilder


@pytest.fixture
def schema() -> FileDescriptorProto:
    file = FileDescriptorProto(name="v1/example.proto", package="discord.events.v1")
    message = file.message_type.add(name="CreatedIntegrationEvent")
    _ = message.field.add(name="id", number=1, type=FieldDescriptorProto.TYPE_STRING)
    _ = file.message_type.add(name="DeletedIntegrationEvent")
    return file


def test_appended_field(builder: ContractBuilder, schema: FileDescriptorProto) -> None:
    updated = deepcopy(schema)
    _ = updated.message_type[0].field.add(
        name="extra", number=2, type=FieldDescriptorProto.TYPE_STRING
    )
    builder.check_schema(schema, updated)


@pytest.mark.parametrize(
    ("field", "value"),
    [("number", 2), ("type", FieldDescriptorProto.TYPE_BOOL)],
)
def test_changed_field(
    builder: ContractBuilder, schema: FileDescriptorProto, field: str, value: int
) -> None:
    updated = deepcopy(schema)
    setattr(updated.message_type[0].field[0], field, value)
    with pytest.raises(ValueError, match="Changed field"):
        builder.check_schema(schema, updated)


def test_field_removal_requires_reservation(
    builder: ContractBuilder, schema: FileDescriptorProto
) -> None:
    updated = deepcopy(schema)
    message = updated.message_type[0]
    field = message.field.pop()
    with pytest.raises(ValueError, match="Changed field"):
        builder.check_schema(schema, updated)

    message.reserved_name.append(field.name)
    _ = message.reserved_range.add(start=field.number, end=field.number + 1)
    builder.check_schema(schema, updated)


def test_changed_confluent_index(
    builder: ContractBuilder, schema: FileDescriptorProto
) -> None:
    updated = deepcopy(schema)
    updated.message_type.reverse()
    with pytest.raises(ValueError, match="Changed message index"):
        builder.check_schema(schema, updated)
