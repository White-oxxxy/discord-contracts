from collections.abc import Mapping
from dataclasses import dataclass

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient, Schema

from src.registry.exception import ReleaseVerificationError
from src.registry.types import SchemaRegistrationPlan, VerifiedSubject


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaReleaseVerifier:
    _reader: AsyncSchemaRegistryClient

    async def verify(
        self, plan: SchemaRegistrationPlan, expected: Mapping[str, int]
    ) -> tuple[VerifiedSubject, ...]:
        await self._reader.clear_caches()
        subjects: list[VerifiedSubject] = []

        for item in plan.registrations:
            found = await self._reader.lookup_schema(
                item.subject, Schema(item.schema_base64, schema_type="PROTOBUF")
            )

            if (
                found.subject != item.subject
                or found.schema_id is None
                or found.schema_id <= 0
                or found.schema_id != expected.get(item.subject)
                or found.version is None
                or found.version <= 0
            ):
                raise ReleaseVerificationError(item.subject)

            subjects.append(
                VerifiedSubject(
                    subject=item.subject,
                    schema_id=found.schema_id,
                    version=found.version,
                    binding=item.binding,
                )
            )

        return tuple(subjects)
