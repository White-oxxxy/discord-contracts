import asyncio
from dataclasses import dataclass

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient, Schema
from confluent_kafka.schema_registry.error import SchemaRegistryError
from httpx2 import TransportError

from src.registry.compatibility import SchemaCompatibilityChecker
from src.registry.exception import UnknownRegistrationResultError
from src.registry.retry import SchemaRegistrationRetryPolicy
from src.registry.types import SchemaRegistration


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaPublisher:
    _client: AsyncSchemaRegistryClient
    _retry: SchemaRegistrationRetryPolicy = SchemaRegistrationRetryPolicy()

    async def publish(self, registration: SchemaRegistration) -> int:
        self._retry.validate()
        checker = SchemaCompatibilityChecker(_client=self._client)
        schema = Schema(registration.schema_base64, schema_type="PROTOBUF")
        attempts = self._retry.settings.max_attempts

        for attempt in range(1, attempts + 2):
            try:
                current = await checker.check_one(registration)
                if current.schema_id is not None:
                    return current.schema_id

                if attempt > attempts:
                    break

                return await self._client.register_schema(registration.subject, schema)
            except SchemaRegistryError as error:
                if (
                    error.http_status_code not in (408, 429)
                    and not 500 <= error.http_status_code < 600
                ):
                    raise
            except (TimeoutError, ConnectionError, TransportError):
                pass

            if attempt <= attempts:
                await asyncio.sleep(self._retry.delay(attempt))

        raise UnknownRegistrationResultError(registration.subject)
