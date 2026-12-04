from dataclasses import dataclass, field

from app.ingestion.exceptions import (
    MalformedCSVError,
    MissingRequiredColumnsError,
    ProviderMismatchError,
)

SUPPORTED_PROVIDERS = frozenset({"aws", "azure", "gcp"})


@dataclass(frozen=True, slots=True)
class ProviderMappingProfile:
    """Configurable column and value mapping profile for a cloud provider CSV export.

    Documented column lists are illustrative profiles for common AWS, Azure, and GCP
    exports rather than guaranteed universal provider schemas.
    """

    provider: str
    data_type: str
    field_candidates: dict[str, tuple[str, ...]]
    required_canonical_fields: frozenset[str]
    signature_headers: frozenset[str] = frozenset()
    raw_payload_columns: tuple[str, ...] = ()
    pricing_model_map: dict[str, str] = field(default_factory=dict)
    metric_name_map: dict[str, str] = field(default_factory=dict)
    unit_map: dict[str, str] = field(default_factory=dict)
    aggregation_type_map: dict[str, str] = field(default_factory=dict)
    ratio_units: frozenset[str] = frozenset()


def resolve_csv_headers(
    csv_headers: list[str],
    profile: ProviderMappingProfile,
    all_profiles: tuple[ProviderMappingProfile, ...],
) -> dict[str, str]:
    """Map actual CSV column headers to canonical fields for the selected profile.

    Validates against duplicate headers, ambiguous multi-candidate matches,
    cross-provider header signatures, and missing required columns.
    """
    if not csv_headers or all(not h.strip() for h in csv_headers):
        raise MalformedCSVError("CSV header row is empty.")

    cleaned_headers: list[str] = []
    seen: set[str] = set()
    for index, raw_header in enumerate(csv_headers):
        header = raw_header.strip()
        if index == 0:
            header = header.lstrip("\ufeff")
        if not header:
            raise MalformedCSVError(
                f"CSV contains an empty column header at position {index + 1}."
            )
        if header in seen:
            raise MalformedCSVError(f"CSV contains duplicate column header '{header}'.")
        seen.add(header)
        cleaned_headers.append(header)

    header_set = set(cleaned_headers)

    for other in all_profiles:
        if other.provider == profile.provider:
            continue
        matched_other = header_set & other.signature_headers
        matched_own = header_set & profile.signature_headers
        if matched_other and not matched_own:
            raise ProviderMismatchError(
                f"CSV headers {sorted(matched_other)} appear to belong to "
                f"'{other.provider}', not cloud account provider '{profile.provider}'."
            )

    resolved: dict[str, str] = {}
    for canonical_field, candidates in profile.field_candidates.items():
        matches = [col for col in candidates if col in header_set]
        if len(matches) > 1:
            raise MissingRequiredColumnsError(
                f"Ambiguous mapping for '{canonical_field}' in '{profile.provider}' "
                f"CSV: multiple candidate columns present ({', '.join(matches)})."
            )
        if len(matches) == 1:
            resolved[canonical_field] = matches[0]

    missing_required = sorted(
        field_name
        for field_name in profile.required_canonical_fields
        if field_name not in resolved
    )
    if missing_required:
        details = ", ".join(
            f"{field_name} (expected one of: {', '.join(profile.field_candidates[field_name])})"
            for field_name in missing_required
        )
        raise MissingRequiredColumnsError(
            f"Missing required {profile.provider} {profile.data_type} CSV columns: {details}."
        )

    return resolved
