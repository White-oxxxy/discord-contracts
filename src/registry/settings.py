from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RegistrationRetrySettings:
    max_attempts: int = 4
    initial_delay_ms: int = 250
    max_delay_ms: int = 5000
