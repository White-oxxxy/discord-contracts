from dataclasses import dataclass
from enum import StrEnum

from discord_python_common.kafka import KafkaTopicBinding

from src.release import ReleaseManifest


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaRegistration:
    binding: KafkaTopicBinding
    subject: str
    file_name: str
    message_name: str
    message_index: int
    schema_base64: str
    imports: tuple[str, ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaRegistrationPlan:
    version: str
    lock_sha256: str
    descriptor_sha256: str
    cluster_id: str
    registrations: tuple[SchemaRegistration, ...]


class RegistrationStatus(StrEnum):
    NEW_SUBJECT = "new_subject"
    NEW_VERSION = "new_version"
    EXISTING = "existing"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CheckedRegistration:
    registration: SchemaRegistration
    status: RegistrationStatus
    schema_id: int | None = None
    version: int | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class VerifiedSubject:
    subject: str
    schema_id: int
    version: int
    binding: KafkaTopicBinding


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaReleaseReport:
    environment: str
    cluster_id: str
    release: ReleaseManifest
    subjects: tuple[VerifiedSubject, ...]
