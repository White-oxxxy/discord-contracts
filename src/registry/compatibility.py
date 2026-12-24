from dataclasses import dataclass

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient, Schema
from confluent_kafka.schema_registry.error import SchemaRegistryError

from src.registry.exception import (
    IncompatibleSchemaError,
    InvalidRegistryResponseError,
    UnexpectedCompatibilityLevelError,
)
from src.registry.types import (
    CheckedRegistration,
    RegistrationStatus,
    SchemaRegistration,
    SchemaRegistrationPlan,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaCompatibilityChecker:
    _client: AsyncSchemaRegistryClient

    async def check(
        self, plan: SchemaRegistrationPlan
    ) -> tuple[CheckedRegistration, ...]:
        await self._client.clear_caches()
        default = await self._client.get_compatibility()
        results: list[CheckedRegistration] = []

        for registration in plan.registrations:
            await self._check_level(registration.subject, default)
            results.append(await self._check_schema(registration))

        return tuple(results)

    async def check_one(self, registration: SchemaRegistration) -> CheckedRegistration:
        await self._client.clear_caches()
        default = await self._client.get_compatibility()
        await self._check_level(registration.subject, default)
        return await self._check_schema(registration)

    async def _check_level(self, subject: str, default: str) -> None:
        try:
            level = await self._client.get_compatibility(subject)
        except SchemaRegistryError as error:
            if error.http_status_code != 404 or error.error_code != 40408:
                raise
            level = default

        if level != "BACKWARD_TRANSITIVE":
            raise UnexpectedCompatibilityLevelError(
                f"{subject}: expected BACKWARD_TRANSITIVE, got {level}"
            )

    async def _check_schema(
        self, registration: SchemaRegistration
    ) -> CheckedRegistration:
        subject = registration.subject
        schema = Schema(registration.schema_base64, schema_type="PROTOBUF")

        try:
            existing = await self._client.lookup_schema(subject, schema)
        except SchemaRegistryError as error:
            if error.http_status_code != 404:
                raise

            match error.error_code:
                case 40401:
                    status = RegistrationStatus.NEW_SUBJECT
                case 40403:
                    status = RegistrationStatus.NEW_VERSION
                case _:
                    raise
        else:
            if (
                existing.subject != subject
                or existing.schema_id is None
                or existing.schema_id <= 0
                or existing.version is None
                or existing.version <= 0
            ):
                raise InvalidRegistryResponseError(subject)

            return CheckedRegistration(
                registration=registration,
                status=RegistrationStatus.EXISTING,
                schema_id=existing.schema_id,
                version=existing.version,
            )

        compatible = await self._client.test_compatibility_all_versions(subject, schema)
        if compatible is not True:
            raise IncompatibleSchemaError(subject)

        return CheckedRegistration(registration=registration, status=status)
