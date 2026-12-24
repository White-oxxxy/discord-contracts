from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import pytest
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError

from src.registry.__main__ import read_topics, read_topology
from src.registry.exception import (
    InvalidBindingsError,
    InvalidReleaseError,
    ReleaseVerificationError,
    SchemaPublicationError,
    UnknownRegistrationResultError,
)
from src.registry.factory import RegistryClientFactory
from src.registry.planner import SchemaRegistrationPlanner
from src.registry.publisher import SchemaPublisher
from src.registry.retry import SchemaRegistrationRetryPolicy
from src.registry.runner import SchemaReleaseRunner
from src.registry.settings import RegistrationRetrySettings
from src.registry.types import SchemaRegistration
from src.release import ReleaseManifest, ReleaseManifestFactory
from src.types import Manifest
from tests.factories.registry import snapshot_for, topology_for


@pytest.fixture
def registration(release: Path) -> SchemaRegistration:
    topology = topology_for(("discord.collector.coverage.v1",))
    return (
        SchemaRegistrationPlanner()
        .plan(
            release,
            lock_sha256=sha256((release / "events.lock").read_bytes()).hexdigest(),
            required={"discord.collector.coverage.v1"},
            topology=topology,
            snapshot=snapshot_for(topology),
        )
        .registrations[0]
    )


@pytest.fixture
def client() -> Mock:
    client = Mock(spec=AsyncSchemaRegistryClient)
    client.get_compatibility.return_value = "BACKWARD_TRANSITIVE"
    client.test_compatibility_all_versions.return_value = True
    client.lookup_schema.side_effect = SchemaRegistryError(404, 40401, "Missing")
    client.register_schema.return_value = 7
    return client


@pytest.mark.parametrize("accepted", [True, False])
async def test_lost_response(
    client: Mock, registration: SchemaRegistration, accepted: bool
) -> None:
    missing = SchemaRegistryError(404, 40401, "Missing")
    found = Mock(subject=registration.subject, schema_id=7, version=1)
    client.lookup_schema.side_effect = [missing, found if accepted else missing]
    client.register_schema.side_effect = [TimeoutError(), 7]

    with patch("src.registry.publisher.asyncio.sleep", new_callable=AsyncMock) as sleep:
        assert await SchemaPublisher(_client=client).publish(registration) == 7

    assert client.lookup_schema.await_count == 2
    assert client.register_schema.await_count == (1 if accepted else 2)
    assert client.test_compatibility_all_versions.await_count == (1 if accepted else 2)
    sleep.assert_awaited_once()


@pytest.mark.parametrize("status", [401, 403, 409, 422])
async def test_permanent_failure(
    client: Mock, registration: SchemaRegistration, status: int
) -> None:
    client.register_schema.side_effect = SchemaRegistryError(status, status, "Rejected")

    with pytest.raises(SchemaRegistryError):
        await SchemaPublisher(_client=client).publish(registration)

    client.register_schema.assert_awaited_once()


async def test_last_attempt_is_reconciled_without_another_write(
    client: Mock, registration: SchemaRegistration
) -> None:
    client.register_schema.side_effect = SchemaRegistryError(503, 503, "Unavailable")
    with (
        patch("src.registry.publisher.asyncio.sleep", new_callable=AsyncMock),
        pytest.raises(UnknownRegistrationResultError),
    ):
        await SchemaPublisher(_client=client).publish(registration)

    assert client.register_schema.await_count == 4
    assert client.lookup_schema.await_count == 5


def test_delay_and_limits() -> None:
    with patch("src.registry.retry.uniform", return_value=0.1) as jitter:
        policy = SchemaRegistrationRetryPolicy()
        assert policy.delay(1) == 0.1
        jitter.assert_called_with(0, 0.25)
        assert policy.delay(10) == 0.1
        jitter.assert_called_with(0, 5)

    for settings in (
        RegistrationRetrySettings(max_attempts=0),
        RegistrationRetrySettings(max_delay_ms=1),
    ):
        with pytest.raises(SchemaPublicationError):
            SchemaRegistrationRetryPolicy(settings=settings).validate()


def test_single_retry_owner(tmp_path: Path) -> None:
    with patch("src.registry.factory.AsyncSchemaRegistryClient") as factory:
        RegistryClientFactory.create("https://registry", tmp_path)

    assert factory.call_args.args[0]["max.retries"] == 0
    with pytest.raises(InvalidReleaseError):
        RegistryClientFactory.create("http://registry", tmp_path)


@pytest.fixture
def artifact(release: Path, manifest: Manifest) -> ReleaseManifest:
    return ReleaseManifestFactory.create(
        release, tag=f"v{manifest['version']}", revision="a" * 40
    )


@pytest.mark.parametrize("resume", [False, True])
async def test_verified_report(
    client: Mock,
    registration: SchemaRegistration,
    release: Path,
    artifact: ReleaseManifest,
    resume: bool,
) -> None:
    reader = Mock(spec=AsyncSchemaRegistryClient)
    reader.lookup_schema.return_value = Mock(
        subject=registration.subject, schema_id=7, version=1
    )
    if resume:
        client.lookup_schema.side_effect = None
        client.lookup_schema.return_value = reader.lookup_schema.return_value

    topology = topology_for((registration.binding.logical_name,))
    snapshot = AsyncMock(return_value=snapshot_for(topology))
    report = await SchemaReleaseRunner(_client=client, _reader=reader).run(
        release,
        environment="staging",
        release=artifact,
        deployed=artifact if resume else None,
        required={registration.binding.logical_name},
        topology=topology,
        snapshot=snapshot,
    )

    assert snapshot.await_count == 2
    assert report.environment == "staging"
    assert report.release == artifact
    assert report.subjects[0].schema_id == 7
    assert report.subjects[0].version == 1
    assert client.register_schema.await_count == int(not resume)
    reader.register_schema.assert_not_awaited()


@pytest.mark.parametrize("change", ["older", "digest", "drift", "identity", "revision"])
async def test_blocked_release(
    client: Mock,
    registration: SchemaRegistration,
    release: Path,
    artifact: ReleaseManifest,
    change: str,
) -> None:
    reader = Mock(spec=AsyncSchemaRegistryClient)
    reader.lookup_schema.return_value = Mock(
        subject=registration.subject, schema_id=8, version=1
    )
    topology = topology_for((registration.binding.logical_name,))
    current = snapshot_for(topology)
    deployed = None
    if change == "older":
        deployed = replace(artifact, version="999.0.0")
    elif change == "digest":
        artifact = replace(artifact, descriptor_sha256="b" * 64)
    elif change == "revision":
        deployed = replace(artifact, revision="b" * 40)

    second = replace(current, cluster_id="foreign") if change == "drift" else current
    with pytest.raises(
        (InvalidReleaseError, InvalidBindingsError, ReleaseVerificationError)
    ):
        await SchemaReleaseRunner(_client=client, _reader=reader).run(
            release,
            environment="staging",
            release=artifact,
            deployed=deployed,
            required={registration.binding.logical_name},
            topology=topology,
            snapshot=AsyncMock(side_effect=[current, second]),
        )

    if change != "identity":
        client.register_schema.assert_not_awaited()


def test_explicit_physical_names() -> None:
    pinned = read_topology("cluster\nlogical physical id\noriginal original-id")
    live = read_topics("cluster\nphysical id\noriginal original-id")
    assert pinned.bindings[0].logical_name == "logical"
    assert pinned.bindings[0].physical_name == live.topics[0].physical_name
    assert pinned.bindings[1].logical_name == live.topics[1].physical_name
    for invalid in ("", "cluster\nmissing-id"):
        with pytest.raises(InvalidBindingsError):
            read_topology(invalid)
        with pytest.raises(InvalidBindingsError):
            read_topics(invalid)
