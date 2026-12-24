from collections.abc import Awaitable, Callable
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from pathlib import Path

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from discord_python_common.kafka import KafkaMetadataSnapshot, KafkaTopologyConfig

from src.registry.compatibility import SchemaCompatibilityChecker
from src.registry.exception import InvalidReleaseError, ReleaseVerificationError
from src.registry.planner import SchemaRegistrationPlanner
from src.registry.publisher import SchemaPublisher
from src.registry.retry import SchemaRegistrationRetryPolicy
from src.registry.types import SchemaReleaseReport
from src.registry.verifier import SchemaReleaseVerifier
from src.release import ReleaseManifest


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaReleaseRunner:
    _client: AsyncSchemaRegistryClient
    _reader: AsyncSchemaRegistryClient
    _retry: SchemaRegistrationRetryPolicy = SchemaRegistrationRetryPolicy()

    async def run(
        self,
        directory: Path,
        *,
        environment: str,
        release: ReleaseManifest,
        deployed: ReleaseManifest | None,
        required: AbstractSet[str],
        topology: KafkaTopologyConfig,
        snapshot: Callable[[], Awaitable[KafkaMetadataSnapshot]],
    ) -> SchemaReleaseReport:
        self._retry.validate()
        if not environment.strip() or self._client is self._reader:
            raise InvalidReleaseError("Expected environment and independent reader")

        planner = SchemaRegistrationPlanner()
        plan = planner.plan(
            directory,
            lock_sha256=release.lock_sha256,
            required=required,
            topology=topology,
            snapshot=await snapshot(),
        )
        if (
            release.format_version != 1
            or release.version != plan.version
            or release.descriptor_sha256 != plan.descriptor_sha256
        ):
            raise InvalidReleaseError("Release does not match the plan")

        if deployed is not None and release != deployed:
            if tuple(map(int, release.version.split("."))) <= tuple(
                map(int, deployed.version.split("."))
            ):
                raise InvalidReleaseError("Stale or conflicting release")

        checker = SchemaCompatibilityChecker(_client=self._client)
        checked = await checker.check(plan)
        refreshed = planner.plan(
            directory,
            lock_sha256=release.lock_sha256,
            required=required,
            topology=topology,
            snapshot=await snapshot(),
        )
        if refreshed != plan:
            raise InvalidReleaseError("Registration plan changed")

        publisher = SchemaPublisher(_client=self._client, _retry=self._retry)
        expected: dict[str, int] = {}
        for result in checked:
            item = result.registration
            identity = result.schema_id
            if identity is None:
                identity = await publisher.publish(item)
            expected[item.subject] = identity

        verified = await SchemaReleaseVerifier(_reader=self._reader).verify(
            plan, expected
        )
        if any(
            previous.version is not None and previous.version != current.version
            for previous, current in zip(checked, verified, strict=True)
        ):
            raise ReleaseVerificationError("Existing registration changed")

        return SchemaReleaseReport(
            environment=environment,
            cluster_id=plan.cluster_id,
            release=release,
            subjects=verified,
        )
