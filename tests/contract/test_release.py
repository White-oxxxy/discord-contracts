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


@pytest.mark.parametrize("change", ["order", "move", "remove"])
def test_incompatible_route(
    release: Path,
    descriptor: bytes,
    manifest: Manifest,
    change: str,
) -> None:
    manifest["version"] = "2.0.0"
    topics = manifest["topics"]
    route = topics["discord.collector.messages.v1"]
    if change == "order":
        route["key_fields"].reverse()
    elif change == "move":
        topics["discord.collector.voice.v1"]["events"].append(route["events"].pop())
    else:
        del topics["discord.collector.messages.v1"]

    with pytest.raises(ValueError, match="Changed Kafka route"):
        check_update(release, descriptor, manifest)


def test_upgrade_from_unrouted_catalog(
    tmp_path: Path,
    release: Path,
    descriptor: bytes,
    manifest: Manifest,
) -> None:
    previous = (release / "events.lock").read_text().split("[topics.", 1)[0]
    previous = previous.replace(manifest["version"], "1.4.0", 1)
    (tmp_path / "events.lock").write_text(previous)
    (tmp_path / "events.pb").write_bytes(descriptor)
    check_update(tmp_path, descriptor, manifest)
