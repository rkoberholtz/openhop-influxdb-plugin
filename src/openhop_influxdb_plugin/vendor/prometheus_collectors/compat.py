from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CollectorConfig:
    """The subset of the upstream PluginConfig that RepeaterCollector reads."""

    repeater_base_url: str
    repeater_api_token: str
    repeater_verify_tls: bool
    collection_timeout_seconds: float

    @property
    def repeater_url(self) -> str:
        return f"{self.repeater_base_url}/api/stats"
