from pathlib import Path

import pytest
from google.protobuf.descriptor_pb2 import FileDescriptorSet

from build import ContractBuilder
from contracts.types import Manifest


@pytest.fixture(scope="session")
def builder() -> ContractBuilder:
    return ContractBuilder()


@pytest.fixture(scope="session")
def release(builder: ContractBuilder, tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("release")
    builder.build(output=directory)
    return directory


@pytest.fixture(scope="session")
def descriptor(release: Path) -> bytes:
    return (release / "events.pb").read_bytes()


@pytest.fixture
def schemas(descriptor: bytes) -> FileDescriptorSet:
    return FileDescriptorSet.FromString(descriptor)


@pytest.fixture
def manifest(builder: ContractBuilder, release: Path) -> Manifest:
    return builder.read_manifest(release)
