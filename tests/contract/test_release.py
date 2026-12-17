from pathlib import Path

import pytest

from build import Manifest, build, check_update


def test_existing_release(release: Path, descriptor: bytes, manifest: Manifest) -> None:
    check_update(release, descriptor, manifest)


def test_changes_require_new_release(
    release: Path, descriptor: bytes, manifest: Manifest
) -> None:
    staged = manifest["events"]["v1"]["MediaStagedIntegrationEvent"]
    staged["source_context"] = "Other"
    with pytest.raises(ValueError, match="newer release"):
        check_update(release, descriptor, manifest)


def test_changed_identity(release: Path, descriptor: bytes, manifest: Manifest) -> None:
    staged = manifest["events"]["v1"]["MediaStagedIntegrationEvent"]
    staged["source_context"] = "Other"
    major = int(manifest["version"].split(".")[0])
    manifest["version"] = f"{major + 1}.0.0"
    with pytest.raises(ValueError, match="Changed event identity"):
        check_update(release, descriptor, manifest)


def test_changed_descriptor_with_unchanged_manifest(
    release: Path, descriptor: bytes, manifest: Manifest
) -> None:
    with pytest.raises(ValueError, match="Invalid descriptor checksum"):
        check_update(release, descriptor + b"invalid", manifest)


def test_build_from_another_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, descriptor: bytes
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", str(tmp_path))
    output = tmp_path / "output"
    build(None, output=output)
    assert (output / "events.pb").read_bytes() == descriptor
