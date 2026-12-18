import pytest

from src.build import ContractBuilder


def test_events_must_be_a_table(builder: ContractBuilder) -> None:
    with pytest.raises(TypeError, match="Expected TOML table events"):
        _ = builder.parse_catalog('version = "1.0.0"\nevents = []')


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("version = 1\n[events.v1]", "Invalid or missing version"),
        ('version = "1.0.0"\n[events.v1.Example]', "Invalid event identity"),
    ],
)
def test_invalid_catalog(builder: ContractBuilder, text: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _ = builder.parse_catalog(text)


@pytest.mark.parametrize("source", ["42", '""', '"  "'])
def test_invalid_source_context(builder: ContractBuilder, source: str) -> None:
    text = f"""
    version = "1.0.0"
    [events.v1.Example]
    source_context = {source}
    event_type = "example.created"
    aggregate_type = "Example"
    """
    with pytest.raises(ValueError, match="Invalid or missing source_context"):
        _ = builder.parse_catalog(text)


@pytest.mark.parametrize(
    "fields",
    ["[]", '[""]', '["guild_id", 1]', '["guild_id", "guild_id"]'],
)
def test_invalid_partition_key(builder: ContractBuilder, fields: str) -> None:
    text = f"""
    version = "1.5.0"
    [events.v1]
    [topics."discord.collector.messages.v1"]
    key_fields = {fields}
    events = ["MessageObservedIntegrationEvent"]
    """
    with pytest.raises(ValueError, match="key_fields"):
        _ = builder.parse_catalog(text)
