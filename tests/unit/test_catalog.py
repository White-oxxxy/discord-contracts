import pytest

from build import parse_catalog


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ('version = "1.0.0"\nevents = []', "Expected TOML table events"),
        ("version = 1\n[events.v1]", "Invalid or missing version"),
        ('version = "1.0.0"\n[events.v1.Example]', "Invalid event identity"),
    ],
)
def test_invalid_catalog(text: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        _ = parse_catalog(text)


@pytest.mark.parametrize("source", ["42", '""', '"  "'])
def test_invalid_source_context(source: str) -> None:
    text = f"""
    version = "1.0.0"
    [events.v1.Example]
    source_context = {source}
    event_type = "example.created"
    aggregate_type = "Example"
    """
    with pytest.raises(ValueError, match="Invalid or missing source_context"):
        _ = parse_catalog(text)
