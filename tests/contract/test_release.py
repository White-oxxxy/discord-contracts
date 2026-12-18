from pathlib import Path
from shutil import copytree

import pytest

from build import ContractBuilder
from contracts.types import Manifest


def test_existing_release(
    builder: ContractBuilder, release: Path, descriptor: bytes, manifest: Manifest
) -> None:
    builder.check_update(release, descriptor, manifest)


def test_changes_require_new_release(
    builder: ContractBuilder, release: Path, descriptor: bytes, manifest: Manifest
) -> None:
    staged = manifest["events"]["v1"]["MediaStagedIntegrationEvent"]
    staged["source_context"] = "Other"
    with pytest.raises(ValueError, match="newer release"):
        builder.check_update(release, descriptor, manifest)


def test_changed_identity(
    builder: ContractBuilder, release: Path, descriptor: bytes, manifest: Manifest
) -> None:
    staged = manifest["events"]["v1"]["MediaStagedIntegrationEvent"]
    staged["source_context"] = "Other"
    major = int(manifest["version"].split(".")[0])
    manifest["version"] = f"{major + 1}.0.0"
    with pytest.raises(ValueError, match="Changed event identity"):
        builder.check_update(release, descriptor, manifest)


def test_changed_descriptor_with_unchanged_manifest(
    builder: ContractBuilder, release: Path, descriptor: bytes, manifest: Manifest
) -> None:
    with pytest.raises(ValueError, match="Invalid descriptor checksum"):
        builder.check_update(release, descriptor + b"invalid", manifest)


def test_build_from_another_directory(
    builder: ContractBuilder,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    descriptor: bytes,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", str(tmp_path))
    output = tmp_path / "output"
    builder.build(output=output)
    assert (output / "events.pb").read_bytes() == descriptor


@pytest.mark.parametrize("change", ["order", "move", "remove"])
def test_incompatible_route(
    builder: ContractBuilder,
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
        builder.check_update(release, descriptor, manifest)


def test_upgrade_from_unrouted_catalog(
    builder: ContractBuilder,
    tmp_path: Path,
    release: Path,
    descriptor: bytes,
    manifest: Manifest,
) -> None:
    previous = (release / "events.lock").read_text().split("[topics.", 1)[0]
    previous = previous.replace(manifest["version"], "1.4.0", 1)
    (tmp_path / "events.lock").write_text(previous)
    (tmp_path / "events.pb").write_bytes(descriptor)
    builder.check_update(tmp_path, descriptor, manifest)


def test_build_from_custom_root(
    builder: ContractBuilder, tmp_path: Path, release: Path
) -> None:
    _ = copytree(builder.root / "protobuf", tmp_path / "protobuf")
    catalog = (builder.root / "events.toml").read_text()
    _ = (tmp_path / "events.toml").write_text(catalog)
    ContractBuilder(root=tmp_path).build(previous=release)
    for artifact in ("events.pb", "events.lock"):
        assert (tmp_path / "dist" / artifact).read_bytes() == (
            release / artifact
        ).read_bytes()
