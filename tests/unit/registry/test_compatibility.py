from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from unittest.mock import Mock, call

import pytest
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient, Schema
from confluent_kafka.schema_registry.error import SchemaRegistryError

from src.registry.compatibility import SchemaCompatibilityChecker
from src.registry.exception import (
    IncompatibleSchemaError,
    InvalidRegistryResponseError,
    UnexpectedCompatibilityLevelError,
)
from src.registry.planner import SchemaRegistrationPlanner
from src.registry.types import RegistrationStatus, SchemaRegistrationPlan
from tests.factories.registry import GUILD_TOPICS, snapshot_for, topology_for


@pytest.fixture
def plan(release: Path) -> SchemaRegistrationPlan:
    topology = topology_for()
    return SchemaRegistrationPlanner().plan(
        release,
        lock_sha256=sha256((release / "events.lock").read_bytes()).hexdigest(),
        required=set(GUILD_TOPICS),
        topology=topology,
        snapshot=snapshot_for(topology),
    )


@pytest.fixture
def registry() -> Mock:
    client = Mock(spec=AsyncSchemaRegistryClient)
    client.get_compatibility.return_value = "BACKWARD_TRANSITIVE"
    client.test_compatibility_all_versions.return_value = True
    return client


async def test_mixed_plan(plan: SchemaRegistrationPlan, registry: Mock) -> None:
    first, second, third = plan.registrations[:3]
    registry.get_compatibility.side_effect = [
        "BACKWARD_TRANSITIVE",
        SchemaRegistryError(404, 40408, "No override"),
        "BACKWARD_TRANSITIVE",
        "BACKWARD_TRANSITIVE",
    ]
    registry.lookup_schema.side_effect = [
        Mock(subject=first.subject, schema_id=17, version=2),
        SchemaRegistryError(404, 40401, "Unknown subject"),
        SchemaRegistryError(404, 40403, "Unknown schema"),
    ]

    results = await SchemaCompatibilityChecker(_client=registry).check(
        replace(plan, registrations=(first, second, third))
    )

    assert [item.status for item in results] == [
        RegistrationStatus.EXISTING,
        RegistrationStatus.NEW_SUBJECT,
        RegistrationStatus.NEW_VERSION,
    ]
    assert [(item.schema_id, item.version) for item in results] == [
        (17, 2),
        (None, None),
        (None, None),
    ]
    registry.clear_caches.assert_awaited_once_with()
    assert registry.test_compatibility_all_versions.await_args_list == [
        call(item.subject, Schema(item.schema_base64, schema_type="PROTOBUF"))
        for item in (second, third)
    ]
    registry.test_compatibility.assert_not_awaited()
    registry.register_schema.assert_not_awaited()
    registry.register_schema_full_response.assert_not_awaited()
    registry.set_compatibility.assert_not_awaited()


@pytest.mark.parametrize("override", [True, False])
async def test_weaker_policy_blocks_lookup(
    plan: SchemaRegistrationPlan, registry: Mock, override: bool
) -> None:
    registry.get_compatibility.side_effect = (
        ["BACKWARD_TRANSITIVE", "BACKWARD"]
        if override
        else ["NONE", SchemaRegistryError(404, 40408, "No override")]
    )

    with pytest.raises(UnexpectedCompatibilityLevelError):
        await SchemaCompatibilityChecker(_client=registry).check(plan)

    registry.lookup_schema.assert_not_awaited()


async def test_subject_overrides_default(
    plan: SchemaRegistrationPlan, registry: Mock
) -> None:
    registry.get_compatibility.side_effect = ["BACKWARD", "BACKWARD_TRANSITIVE"]
    registry.lookup_schema.side_effect = SchemaRegistryError(404, 40401, "Missing")

    results = await SchemaCompatibilityChecker(_client=registry).check(
        replace(plan, registrations=plan.registrations[:1])
    )

    assert results[0].status == RegistrationStatus.NEW_SUBJECT


async def test_conflict_blocks_entire_plan(
    plan: SchemaRegistrationPlan, registry: Mock
) -> None:
    registry.lookup_schema.side_effect = SchemaRegistryError(404, 40403, "Missing")
    registry.test_compatibility_all_versions.side_effect = [True, False]

    with pytest.raises(IncompatibleSchemaError) as error:
        await SchemaCompatibilityChecker(_client=registry).check(plan)

    assert str(error.value) == plan.registrations[1].subject
    assert registry.lookup_schema.await_count == 2
    registry.register_schema.assert_not_awaited()


@pytest.mark.parametrize(
    ("status", "code"),
    [(403, 40301), (404, 40402), (404, 40408), (429, 42901), (500, 40403)],
)
async def test_lookup_failure_is_not_absence(
    plan: SchemaRegistrationPlan, registry: Mock, status: int, code: int
) -> None:
    registry.lookup_schema.side_effect = SchemaRegistryError(
        status, code, "Unavailable"
    )

    with pytest.raises(SchemaRegistryError):
        await SchemaCompatibilityChecker(_client=registry).check(plan)

    registry.test_compatibility_all_versions.assert_not_awaited()


async def test_policy_failure_does_not_inherit(
    plan: SchemaRegistrationPlan, registry: Mock
) -> None:
    registry.get_compatibility.side_effect = [
        "BACKWARD_TRANSITIVE",
        SchemaRegistryError(404, 40401, "Unknown"),
    ]

    with pytest.raises(SchemaRegistryError):
        await SchemaCompatibilityChecker(_client=registry).check(plan)

    registry.lookup_schema.assert_not_awaited()


async def test_invalid_identity(plan: SchemaRegistrationPlan, registry: Mock) -> None:
    registry.lookup_schema.return_value = Mock(
        subject=plan.registrations[0].subject, schema_id=None, version=1
    )

    with pytest.raises(InvalidRegistryResponseError):
        await SchemaCompatibilityChecker(_client=registry).check(plan)


async def test_timeout_during_check(
    plan: SchemaRegistrationPlan, registry: Mock
) -> None:
    registry.lookup_schema.side_effect = SchemaRegistryError(404, 40403, "Missing")
    registry.test_compatibility_all_versions.side_effect = TimeoutError()

    with pytest.raises(TimeoutError):
        await SchemaCompatibilityChecker(_client=registry).check(plan)

    registry.register_schema.assert_not_awaited()
