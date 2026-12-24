from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from shutil import copytree
from unittest.mock import patch

import pytest
from discord_python_common.kafka import KafkaTopologyConfig
from google.protobuf.descriptor_pb2 import FileDescriptorSet

from src.registry.exception import InvalidBindingsError, InvalidReleaseError
from src.registry.planner import SchemaRegistrationPlanner
from src.registry.types import SchemaRegistrationPlan
from tests.factories.registry import GUILD_TOPICS, snapshot_for, topology_for


def plan(directory: Path, topology: KafkaTopologyConfig) -> SchemaRegistrationPlan:
    return SchemaRegistrationPlanner().plan(
        directory,
        lock_sha256=sha256((directory / "events.lock").read_bytes()).hexdigest(),
        required=set(GUILD_TOPICS),
        topology=topology,
        snapshot=snapshot_for(topology),
    )


def test_order_independent_of_bindings(release: Path) -> None:
    topology = topology_for()
    expected = plan(release, topology)
    shuffled = replace(topology, bindings=topology.bindings[::-1])

    assert plan(release, shuffled) == expected
    subjects = [item.subject for item in expected.registrations]
    assert subjects == sorted(set(subjects))


@pytest.mark.parametrize("filename", ["events.lock", "events.pb"])
def test_changed_release(release: Path, tmp_path: Path, filename: str) -> None:
    directory = copytree(release, tmp_path / "release")
    lock = (directory / "events.lock").read_bytes()
    target = directory / filename
    target.write_bytes(target.read_bytes() + b"\n")
    topology = topology_for()

    with pytest.raises(InvalidReleaseError, match=filename):
        SchemaRegistrationPlanner().plan(
            directory,
            lock_sha256=sha256(lock).hexdigest(),
            required=set(GUILD_TOPICS),
            topology=topology,
            snapshot=snapshot_for(topology),
        )


@pytest.mark.parametrize("change", ["broken", "external", "catalog"])
def test_invalid_artifact(
    release: Path, schemas: FileDescriptorSet, tmp_path: Path, change: str
) -> None:
    directory = copytree(release, tmp_path / "release")
    lock = directory / "events.lock"
    descriptor = directory / "events.pb"
    checksum = sha256(descriptor.read_bytes()).hexdigest()

    if change == "broken":
        descriptor.write_bytes(b"\xff")
    elif change == "external":
        schemas.file[0].dependency.append("external.proto")
        descriptor.write_bytes(schemas.SerializeToString())
    else:
        lock.write_text(lock.read_text().replace("guild_id", "missing_field"))

    updated = sha256(descriptor.read_bytes()).hexdigest()
    lock.write_text(lock.read_text().replace(checksum, updated))

    with pytest.raises(InvalidReleaseError):
        plan(directory, topology_for())


@pytest.mark.parametrize(
    "change",
    ["missing", "extra", "logical", "physical", "id", "foreign", "prefix"],
)
def test_invalid_bindings(release: Path, change: str) -> None:
    topology = topology_for()
    first, second, *rest = topology.bindings
    bindings = topology.bindings

    match change:
        case "missing":
            bindings = bindings[1:]
        case "extra":
            bindings = topology_for(
                (*GUILD_TOPICS, "discord.analytics.media.v1")
            ).bindings
        case "logical":
            bindings = (*bindings, first)
        case "physical":
            bindings = (
                first,
                replace(second, physical_name=first.physical_name),
                *rest,
            )
        case "id":
            bindings = (first, replace(second, topic_id=first.topic_id), *rest)
        case "foreign":
            bindings = (
                first,
                replace(second, physical_name="discord.analytics.media.v1"),
                *rest,
            )
        case "prefix":
            bindings = (first, replace(second, physical_name="foreign"), *rest)
        case _:
            pytest.fail(f"Unknown test case {change}")

    with pytest.raises(InvalidBindingsError):
        plan(release, replace(topology, bindings=bindings))


@pytest.mark.parametrize("change", ["unknown", "cluster", "identity"])
def test_unverified_routes(release: Path, change: str) -> None:
    topics = ("discord.unknown.sample.v1",) if change == "unknown" else GUILD_TOPICS
    topology = topology_for(topics)
    snapshot = snapshot_for(topology)

    if change == "cluster":
        snapshot = replace(snapshot, cluster_id="other")
    elif change == "identity":
        snapshot = replace(snapshot, topics=snapshot.topics[1:])

    with pytest.raises(InvalidBindingsError):
        SchemaRegistrationPlanner().plan(
            release,
            lock_sha256=sha256((release / "events.lock").read_bytes()).hexdigest(),
            required=set(topics),
            topology=topology,
            snapshot=snapshot,
        )


def test_subject_collision(release: Path) -> None:
    with (
        patch(
            "src.registry.planner.topic_record_subject_name_strategy",
            return_value="duplicate",
        ),
        pytest.raises(InvalidBindingsError, match="duplicate subject"),
    ):
        plan(release, topology_for())
