from pathlib import Path
from urllib.parse import urlsplit

from confluent_kafka.schema_registry import AsyncSchemaRegistryClient

from src.registry.exception import InvalidReleaseError


class RegistryClientFactory:
    @staticmethod
    def create(url: str, tls: Path) -> AsyncSchemaRegistryClient:
        address = urlsplit(url)
        if (
            address.scheme != "https"
            or not address.hostname
            or address.username is not None
            or address.query
            or address.fragment
            or "," in url
        ):
            raise InvalidReleaseError("Expected one HTTPS registry endpoint")

        return AsyncSchemaRegistryClient(
            {
                "url": url,
                "ssl.ca.location": str(tls / "ca.pem"),
                "ssl.certificate.location": str(tls / "cert.pem"),
                "ssl.key.location": str(tls / "key.pem"),
                "max.retries": 0,
                "timeout": 10,
            }
        )
