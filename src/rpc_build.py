import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RpcBuilder:
    root: Path = Path(__file__).resolve().parents[1]

    def build(self, *, output: Path | None = None) -> None:
        source = self.root / "src" / "rpc"
        destination = self.root / "dist" if output is None else output
        with TemporaryDirectory() as directory:
            project = Path(directory)
            _ = copyfile(source / "package.toml", project / "pyproject.toml")
            self._generate(source, project)
            _ = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "hatchling",
                    "build",
                    "-t",
                    "wheel",
                    "-d",
                    destination.resolve(),
                ],
                cwd=project,
                check=True,
            )

    @staticmethod
    def _generate(source: Path, project: Path) -> None:
        scripts = Path(sys.executable).parent
        _ = subprocess.run(
            [
                sys.executable,
                "-m",
                "grpc_tools.protoc",
                f"-I{source}",
                f"--plugin=protoc-gen-mypy={scripts / 'protoc-gen-mypy'}",
                f"--plugin=protoc-gen-mypy_grpc={scripts / 'protoc-gen-mypy_grpc'}",
                f"--python_out={project}",
                f"--grpc_python_out={project}",
                f"--mypy_out={project}",
                f"--mypy_grpc_out={project}",
                *sorted(source.rglob("*.proto")),
            ],
            check=True,
        )
        package = project / "discord_rpc"
        (package / "py.typed").touch()
        (package / "__init__.py").touch()
        for path in package.rglob("*"):
            if path.is_dir():
                (path / "__init__.py").touch()


if __name__ == "__main__":
    RpcBuilder().build()
