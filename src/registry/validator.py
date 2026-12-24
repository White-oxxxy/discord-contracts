from collections.abc import Set as AbstractSet

from discord_python_common.kafka import (
    KafkaMetadataSnapshot,
    KafkaTopology,
    KafkaTopologyConfig,
    KafkaTopologyException,
)

from src.registry.exception import InvalidBindingsError


class RegistrationBindingsValidator:
    @staticmethod
    def validate(
        topology: KafkaTopologyConfig,
        snapshot: KafkaMetadataSnapshot,
        required: AbstractSet[str],
        catalog: AbstractSet[str],
    ) -> None:
        try:
            routes = KafkaTopology(topology, required=required)
            routes.verify(snapshot)
        except KafkaTopologyException as error:
            raise InvalidBindingsError(str(error)) from error

        if unknown := required - catalog:
            raise InvalidBindingsError(f"Unknown routes: {sorted(unknown)}")

        for binding in topology.bindings:
            physical = binding.physical_name
            if not physical.startswith("discord.") or physical == "discord.":
                raise InvalidBindingsError(f"Unsupported physical topic: {physical}")

            if physical in catalog and physical != binding.logical_name:
                raise InvalidBindingsError(
                    f"Topic belongs to another route: {physical}"
                )
