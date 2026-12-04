from app.ingestion.exceptions import UnsupportedProviderError
from app.ingestion.mappings.aws import AWS_BILLING_PROFILE, AWS_UTILIZATION_PROFILE
from app.ingestion.mappings.azure import AZURE_BILLING_PROFILE, AZURE_UTILIZATION_PROFILE
from app.ingestion.mappings.base import (
    SUPPORTED_PROVIDERS,
    ProviderMappingProfile,
    resolve_csv_headers,
)
from app.ingestion.mappings.gcp import GCP_BILLING_PROFILE, GCP_UTILIZATION_PROFILE

BILLING_PROFILES: dict[str, ProviderMappingProfile] = {
    "aws": AWS_BILLING_PROFILE,
    "azure": AZURE_BILLING_PROFILE,
    "gcp": GCP_BILLING_PROFILE,
}

UTILIZATION_PROFILES: dict[str, ProviderMappingProfile] = {
    "aws": AWS_UTILIZATION_PROFILE,
    "azure": AZURE_UTILIZATION_PROFILE,
    "gcp": GCP_UTILIZATION_PROFILE,
}

ALL_BILLING_PROFILES: tuple[ProviderMappingProfile, ...] = tuple(BILLING_PROFILES.values())
ALL_UTILIZATION_PROFILES: tuple[ProviderMappingProfile, ...] = tuple(
    UTILIZATION_PROFILES.values()
)


def get_billing_profile(provider: str) -> ProviderMappingProfile:
    """Return the billing mapping profile for a supported cloud provider."""
    normalized = provider.strip().lower()
    if normalized not in SUPPORTED_PROVIDERS:
        raise UnsupportedProviderError(f"Unsupported cloud provider '{provider}'.")
    return BILLING_PROFILES[normalized]


def get_utilization_profile(provider: str) -> ProviderMappingProfile:
    """Return the utilization mapping profile for a supported cloud provider."""
    normalized = provider.strip().lower()
    if normalized not in SUPPORTED_PROVIDERS:
        raise UnsupportedProviderError(f"Unsupported cloud provider '{provider}'.")
    return UTILIZATION_PROFILES[normalized]


__all__ = [
    "ALL_BILLING_PROFILES",
    "ALL_UTILIZATION_PROFILES",
    "AWS_BILLING_PROFILE",
    "AWS_UTILIZATION_PROFILE",
    "AZURE_BILLING_PROFILE",
    "AZURE_UTILIZATION_PROFILE",
    "BILLING_PROFILES",
    "GCP_BILLING_PROFILE",
    "GCP_UTILIZATION_PROFILE",
    "ProviderMappingProfile",
    "SUPPORTED_PROVIDERS",
    "UTILIZATION_PROFILES",
    "get_billing_profile",
    "get_utilization_profile",
    "resolve_csv_headers",
]
