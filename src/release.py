import json
import re
import sys
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path

from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.message import DecodeError

from src.build import ContractBuilder
from src.registry.exception import InvalidReleaseError


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseManifest:
    format_version: int
    version: str
    revision: str
    lock_sha256: str
    descriptor_sha256: str


class ReleaseManifestFactory:
    @staticmethod
    def load(content: bytes) -> ReleaseManifest:
        try:
            manifest = ReleaseManifest(**json.loads(content))
        except (ValueError, TypeError) as error:
            raise InvalidReleaseError("Malformed release manifest") from error

        try:
            valid = (
                type(manifest.format_version) is int
                and manifest.format_version == 1
                and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", manifest.version)
                and re.fullmatch(r"[a-f0-9]{40}", manifest.revision)
                and re.fullmatch(r"[a-f0-9]{64}", manifest.lock_sha256)
                and re.fullmatch(r"[a-f0-9]{64}", manifest.descriptor_sha256)
            )
        except TypeError:
            valid = False

        if not valid:
            raise InvalidReleaseError("Invalid release metadata")

        return manifest

    @staticmethod
    def create(directory: Path, *, tag: str, revision: str) -> ReleaseManifest:
        if not re.fullmatch(r"[a-f0-9]{40}", revision):
            raise InvalidReleaseError("Invalid release commit")

        builder = ContractBuilder()
        try:
            lock = (directory / "events.lock").read_bytes()
            catalog = builder.parse_manifest(lock)
            data = (directory / "events.pb").read_bytes()
            builder.check_catalog(FileDescriptorSet.FromString(data), catalog)
        except (OSError, DecodeError, ValueError, TypeError) as error:
            raise InvalidReleaseError("Invalid release files") from error

        if tag != f"v{catalog['version']}":
            raise InvalidReleaseError("Tag does not match the catalog version")

        if sha256(data).hexdigest() != catalog["sha256"]:
            raise InvalidReleaseError("Invalid descriptor checksum")

        return ReleaseManifest(
            format_version=1,
            version=catalog["version"],
            revision=revision,
            lock_sha256=sha256(lock).hexdigest(),
            descriptor_sha256=catalog["sha256"],
        )


if __name__ == "__main__":
    directory = Path(sys.argv[1])
    release = ReleaseManifestFactory.create(
        directory, tag=sys.argv[2], revision=sys.argv[3]
    )
    print(json.dumps(asdict(release), sort_keys=True, indent=2))
