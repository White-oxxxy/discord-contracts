from discord_python_common.kafka import (
    KafkaMetadataSnapshot,
    KafkaTopicBinding,
    KafkaTopicMetadata,
    KafkaTopologyConfig,
    topic_id_from_bits,
)

GUILD_TOPICS = (
    "discord.collector.directory.v1",
    "discord.collector.coverage.v1",
    "discord.guilddirectory.channels.v1",
    "discord.guilddirectory.members.v1",
    "discord.guilddirectory.profiles.v1",
    "discord.guilddirectory.roles.v1",
)


def topology_for(
    topics: tuple[str, ...] = GUILD_TOPICS,
    suffix: str = "",
) -> KafkaTopologyConfig:
    return KafkaTopologyConfig(
        cluster_id="test-cluster",
        bindings=tuple(
            KafkaTopicBinding(
                logical_name=name,
                physical_name=name + suffix,
                topic_id=topic_id_from_bits(1, index),
            )
            for index, name in enumerate(topics)
        ),
    )


def snapshot_for(topology: KafkaTopologyConfig) -> KafkaMetadataSnapshot:
    return KafkaMetadataSnapshot(
        cluster_id=topology.cluster_id,
        topics=tuple(
            KafkaTopicMetadata(
                physical_name=binding.physical_name,
                topic_id=binding.topic_id,
            )
            for binding in topology.bindings
        ),
    )
