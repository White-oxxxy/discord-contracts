default:
    @just --list

build previous="":
    uv run --locked python build.py "{{ previous }}"

check previous="": (build previous) test

test:
    uv run --locked pytest --cov=build

unit:
    uv run --locked pytest tests/unit

contract:
    uv run --locked pytest tests/contract
