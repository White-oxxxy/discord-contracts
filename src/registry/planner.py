from base64 import b64encode
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from confluent_kafka.schema_registry import topic_record_subject_name_strategy
from confluent_kafka.serialization import MessageField, SerializationContext
from discord_python_common.kafka import KafkaMetadataSnapshot, KafkaTopologyConfig
from google.protobuf import timestamp_pb2
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.message import DecodeError

from src.build import ContractBuilder
from src.registry.exception import InvalidBindingsError, InvalidReleaseError
from src.registry.types import SchemaRegistration, SchemaRegistrationPlan
from src.registry.validator import RegistrationBindingsValidator
from src.types import Manifest


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaRegistrationPlanner:
    _builder: ContractBuilder = ContractBuilder()

    def plan(
        self,
        directory: Path,
        *,
        lock_sha256: str,
        required: AbstractSet[str],
        topology: KafkaTopologyConfig,
        snapshot: KafkaMetadataSnapshot,
    ) -> SchemaRegistrationPlan:
        manifest, pool = self._load(directory, lock_sha256)
        topics = manifest["topics"]
        RegistrationBindingsValidator.validate(
            topology, snapshot, required, topics.keys()
        )

        registrations: dict[str, SchemaRegistration] = {}
        for binding in topology.bindings:
            logical = binding.logical_name
            version = logical.rsplit(".", 1)[1]
            context = SerializationContext(binding.physical_name, MessageField.VALUE)

            for event in topics[logical]["events"]:
                name = f"discord.events.{version}.{event}"
                subject = topic_record_subject_name_strategy(context, name)

                if not subject or subject in registrations:
                    raise InvalidBindingsError(
                        f"Invalid or duplicate subject: {subject}"
                    )

                message = pool.FindMessageTypeByName(name)
                schema = message.file
                registrations[subject] = SchemaRegistration(
                    binding=binding,
                    subject=subject,
                    file_name=schema.name,
                    message_name=name,
                    message_index=list(schema.message_types_by_name).index(event),
                    schema_base64=b64encode(schema.serialized_pb).decode("ascii"),
                    imports=tuple(item.name for item in schema.dependencies),
                )

        return SchemaRegistrationPlan(
            version=manifest["version"],
            lock_sha256=lock_sha256,
            descriptor_sha256=manifest["sha256"],
            cluster_id=topology.cluster_id,
            registrations=tuple(registrations[key] for key in sorted(registrations)),
        )

    def _load(
        self, directory: Path, lock_sha256: str
    ) -> tuple[Manifest, DescriptorPool]:
        try:
            lock = (directory / "events.lock").read_bytes()
            if sha256(lock).hexdigest() != lock_sha256:
                raise InvalidReleaseError("Unexpected events.lock checksum")

            manifest = self._builder.parse_manifest(lock)
            data = (directory / "events.pb").read_bytes()
            if sha256(data).hexdigest() != manifest["sha256"]:
                raise InvalidReleaseError("Unexpected events.pb checksum")

            schemas = FileDescriptorSet.FromString(data)
            self._builder.check_catalog(schemas, manifest)

            pool = DescriptorPool()
            pool.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
            for schema in schemas.file:
                for dependency in schema.dependency:
                    if dependency != timestamp_pb2.DESCRIPTOR.name:
                        raise InvalidReleaseError(f"Unsupported import: {dependency}")

                pool.Add(schema)
        except (OSError, DecodeError, ValueError, TypeError) as error:
            raise InvalidReleaseError(f"Invalid contract release: {error}") from error

        return manifest, pool
