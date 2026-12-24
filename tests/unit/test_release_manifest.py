import json
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

import pytest

from src.registry.exception import InvalidReleaseError
from src.release import ReleaseManifestFactory
from src.types import Manifest


def test_manifest(release: Path, manifest: Manifest) -> None:
    result = ReleaseManifestFactory.create(
        release, tag=f"v{manifest['version']}", revision="1" * 40
    )

    assert (
        result.lock_sha256 == sha256((release / "events.lock").read_bytes()).hexdigest()
    )
    assert result.descriptor_sha256 == manifest["sha256"]
    assert ReleaseManifestFactory.load(json.dumps(asdict(result)).encode()) == result


@pytest.mark.parametrize("tag,revision", [("v0.0.0", "a" * 40), ("v1.9.0", "HEAD")])
def test_bad_identity(release: Path, tag: str, revision: str) -> None:
    with pytest.raises(InvalidReleaseError):
        ReleaseManifestFactory.create(release, tag=tag, revision=revision)


@pytest.mark.parametrize(
    "field,value",
    [("format_version", True), ("version", 1), ("revision", "HEAD"), ("extra", None)],
)
def test_bad_metadata(
    release: Path, manifest: Manifest, field: str, value: object
) -> None:
    result = ReleaseManifestFactory.create(
        release, tag=f"v{manifest['version']}", revision="1" * 40
    )
    fields = asdict(result)
    fields[field] = value

    with pytest.raises(InvalidReleaseError):
        ReleaseManifestFactory.load(json.dumps(fields).encode())
