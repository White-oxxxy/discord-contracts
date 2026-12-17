from pathlib import Path

import pytest
from google.protobuf.descriptor_pb2 import FileDescriptorSet

from build import Manifest, build, read_manifest


@pytest.fixture(scope="session")
def release(tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("release")
    build(None, output=directory)
    return directory


@pytest.fixture(scope="session")
def descriptor(release: Path) -> bytes:
    return (release / "events.pb").read_bytes()


@pytest.fixture
def schemas(descriptor: bytes) -> FileDescriptorSet:
    return FileDescriptorSet.FromString(descriptor)


@pytest.fixture
def manifest(release: Path) -> Manifest:
    return read_manifest(release)
