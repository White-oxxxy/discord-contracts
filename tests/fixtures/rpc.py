import sys
from importlib import import_module
from pathlib import Path
from types import ModuleType

import pytest

from src.rpc_build import RpcBuilder


@pytest.fixture(scope="session")
def rpc_wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    output = tmp_path_factory.mktemp("rpc")
    RpcBuilder().build(output=output)
    (wheel,) = output.glob("discord_rpc-*.whl")
    return wheel


@pytest.fixture
def rpc_package(rpc_wheel: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "path", [str(rpc_wheel), *sys.path])


@pytest.fixture
def access_messages(rpc_package: None) -> ModuleType:
    return import_module("discord_rpc.access.v1.access_pb2")


@pytest.fixture
def access_service(rpc_package: None) -> ModuleType:
    return import_module("discord_rpc.access.v1.access_pb2_grpc")
