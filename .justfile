default:
    @just --list

build previous="":
    uv run --locked python -m src.build "{{ previous }}"

build-rpc:
    uv run --locked python -m src.rpc_build

check previous="": (build previous) build-rpc test

test:
    uv run --locked pytest --cov=src

unit:
    uv run --locked pytest tests/unit

contract:
    uv run --locked pytest tests/contract
