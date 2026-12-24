import argparse
import asyncio
import json
import subprocess
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from discord_python_common.kafka import (
    KafkaMetadataSnapshot,
    KafkaTopicBinding,
    KafkaTopicMetadata,
    KafkaTopologyConfig,
)

from src.registry.exception import InvalidBindingsError, InvalidReleaseError
from src.registry.factory import RegistryClientFactory
from src.registry.runner import SchemaReleaseRunner
from src.release import ReleaseManifestFactory


def read_topics(content: str) -> KafkaMetadataSnapshot:
    lines = content.splitlines()
    if not lines:
        raise InvalidBindingsError("Missing Kafka cluster ID")

    topics: list[KafkaTopicMetadata] = []
    for line in lines[1:]:
        fields = line.split()
        if len(fields) != 2:
            raise InvalidBindingsError("Expected physical name and topic ID")

        topics.append(KafkaTopicMetadata(physical_name=fields[0], topic_id=fields[1]))

    return KafkaMetadataSnapshot(cluster_id=lines[0], topics=tuple(topics))


def read_topology(content: str) -> KafkaTopologyConfig:
    lines = content.splitlines()
    if not lines:
        raise InvalidBindingsError("Missing Kafka cluster ID")

    bindings: list[KafkaTopicBinding] = []
    for line in lines[1:]:
        fields = line.split()
        if len(fields) == 2:
            logical, identity = fields
            physical = logical
        elif len(fields) == 3:
            logical, physical, identity = fields
        else:
            raise InvalidBindingsError("Invalid Kafka topic binding")

        bindings.append(
            KafkaTopicBinding(
                logical_name=logical, physical_name=physical, topic_id=identity
            )
        )

    return KafkaTopologyConfig(cluster_id=lines[0], bindings=tuple(bindings))


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--environment", required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--publisher-tls", type=Path, required=True)
    parser.add_argument("--reader-tls", type=Path, required=True)
    parser.add_argument("--bindings", type=Path, required=True)
    parser.add_argument("--topic", action="append", required=True)
    previous = parser.add_mutually_exclusive_group(required=True)
    previous.add_argument("--deployed", type=Path)
    previous.add_argument("--initial", action="store_true")
    parser.add_argument("--snapshot-command", nargs=argparse.REMAINDER, required=True)
    args = parser.parse_args()

    directory: Path = args.directory
    data = (directory / "events.release.json").read_bytes()
    if sha256(data).hexdigest() != args.manifest_sha256:
        raise InvalidReleaseError("Unexpected release manifest checksum")

    release = ReleaseManifestFactory.load(data)
    deployed = None
    if args.deployed:
        deployed = ReleaseManifestFactory.load(args.deployed.read_bytes())

    if (
        not args.snapshot_command
        or args.publisher_tls.resolve() == args.reader_tls.resolve()
    ):
        raise InvalidReleaseError("Expected a metadata command and separate TLS roles")

    topology = read_topology(args.bindings.read_text())

    async def snapshot() -> KafkaMetadataSnapshot:
        output = await asyncio.to_thread(
            subprocess.check_output, args.snapshot_command, text=True, timeout=60
        )
        return read_topics(output)

    async with (
        RegistryClientFactory.create(args.url, args.publisher_tls) as client,
        RegistryClientFactory.create(args.url, args.reader_tls) as reader,
    ):
        report = await SchemaReleaseRunner(_client=client, _reader=reader).run(
            directory,
            environment=args.environment,
            release=release,
            deployed=deployed,
            required=set(args.topic),
            topology=topology,
            snapshot=snapshot,
        )

    print(json.dumps(asdict(report), sort_keys=True))


if __name__ == "__main__":
    asyncio.run(main())
