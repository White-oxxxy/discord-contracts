from pathlib import Path
from zipfile import ZipFile


def test_typed_access_package(rpc_wheel: Path) -> None:
    with ZipFile(rpc_wheel) as wheel:
        assert "discord_rpc/py.typed" in wheel.namelist()
        for module in ("access_pb2", "access_pb2_grpc"):
            path = f"discord_rpc/access/v1/{module}"
            assert wheel.read(f"{path}.py")
            assert wheel.read(f"{path}.pyi")
