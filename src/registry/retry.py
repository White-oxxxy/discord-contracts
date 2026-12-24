from dataclasses import dataclass
from random import uniform

from src.registry.exception import SchemaPublicationError
from src.registry.settings import RegistrationRetrySettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaRegistrationRetryPolicy:
    settings: RegistrationRetrySettings = RegistrationRetrySettings()

    def validate(self) -> None:
        settings = self.settings
        for value in (
            settings.max_attempts,
            settings.initial_delay_ms,
            settings.max_delay_ms,
        ):
            if type(value) is not int or value < 1:
                raise SchemaPublicationError("Invalid retry settings")

        if settings.initial_delay_ms > settings.max_delay_ms:
            raise SchemaPublicationError("Invalid retry delay range")

    def delay(self, attempt: int) -> float:
        limit = min(
            self.settings.max_delay_ms,
            self.settings.initial_delay_ms * 2 ** (attempt - 1),
        )
        return uniform(0, limit / 1000)
