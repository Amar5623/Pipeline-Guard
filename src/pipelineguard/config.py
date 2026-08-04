"""
Configuration for PipelineGuard.

All configuration is sourced from environment variables — nothing is
hardcoded. See .env.example at the repo root for the full list of
expected variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or invalid."""


@dataclass(frozen=True)
class DataHubConfig:
    gms_url: str
    gms_token: str

    @classmethod
    def from_env(cls) -> "DataHubConfig":
        gms_url = os.environ.get("DATAHUB_GMS_URL")
        if not gms_url:
            raise ConfigError(
                "DATAHUB_GMS_URL is not set. Point it at your local DataHub "
                "GMS instance, e.g. http://localhost:8080. "
                "Copy .env.example to .env and fill it in."
            )

        # Local quickstart doesn't enforce auth, but mcp-server-datahub still
        # expects the env var to be present. We never hardcode a real token
        # here — an empty local dev value is fine, a real deployment must
        # set DATAHUB_GMS_TOKEN explicitly.
        gms_token = os.environ.get("DATAHUB_GMS_TOKEN", "")

        return cls(gms_url=gms_url, gms_token=gms_token)


def mutation_enabled_env() -> dict[str, str]:
    """
    Env override to pass to a mutation-capable MCP subprocess.
    Kept separate from DataHubConfig on purpose: the read-only Context
    Fetcher and the write-back module each build their own explicit env,
    so it's never ambiguous which one is allowed to mutate the graph.
    """
    return {"TOOLS_IS_MUTATION_ENABLED": "true"}


def read_only_env() -> dict[str, str]:
    return {"TOOLS_IS_MUTATION_ENABLED": "false"}
