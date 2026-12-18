default:
    @just --list

build previous="":
    uv run --locked python -m src.build "{{ previous }}"

check previous="": (build previous) test

test:
    uv run --locked pytest --cov=src

unit:
    uv run --locked pytest tests/unit

contract:
    uv run --locked pytest tests/contract
