from app.ingestion.mappings.base import ProviderMappingProfile

GCP_BILLING_PROFILE = ProviderMappingProfile(
    provider="gcp",
    data_type="billing",
    field_candidates={
        "provider_resource_id": (
            "resource.name",
            "resource.global_name",
            "provider_resource_id",
        ),
        "provider_service": ("service.description", "provider_service"),
        "region": ("location.region", "location.location", "region"),
        "billing_period_start": ("billing_period_start",),
        "billing_period_end": ("billing_period_end",),
        "invoice_month": ("invoice.month",),
        "usage_start_at": ("usage_start_time", "usage_start_at"),
        "usage_end_at": ("usage_end_time", "usage_end_at"),
        "usage_type": ("sku.description", "usage_type"),
        "usage_quantity": ("usage.amount", "usage_quantity"),
        "usage_unit": ("usage.unit", "usage_unit"),
        "cost_amount": ("cost", "cost_amount"),
        "currency": ("currency",),
        "pricing_model": ("pricing_model",),
        "source_line_item_id": ("line_item_id", "source_line_item_id"),
        "provider": ("provider",),
    },
    required_canonical_fields=frozenset(
        {
            "provider_service",
            "cost_amount",
            "currency",
        }
    ),
    signature_headers=frozenset(
        {
            "service.description",
            "sku.description",
            "usage.amount",
            "invoice.month",
        }
    ),
    raw_payload_columns=(
        "sku.id",
        "credits",
        "project.id",
        "invoice.month",
    ),
    pricing_model_map={
        "ondemand": "on_demand",
        "on_demand": "on_demand",
        "committed_use": "committed_use",
        "cud": "committed_use",
        "preemptible": "spot",
        "spot": "spot",
    },
    unit_map={
        "seconds": "seconds",
        "hour": "hours",
        "hours": "hours",
        "gibibyte month": "gb_month",
        "gb_month": "gb_month",
        "byte-seconds": "byte_seconds",
        "bytes": "bytes",
        "requests": "requests",
    },
)

GCP_UTILIZATION_PROFILE = ProviderMappingProfile(
    provider="gcp",
    data_type="utilization",
    field_candidates={
        "provider_resource_id": (
            "resource.labels.instance_id",
            "resource_id",
            "provider_resource_id",
        ),
        "metric_name": ("metric.type", "metric_name"),
        "metric_value": ("value", "metric_value"),
        "unit": ("unit",),
        "measured_at": ("interval.end_time", "timestamp", "measured_at"),
        "window_start_at": ("interval.start_time", "window_start_at"),
        "window_end_at": ("interval.end_time", "window_end_at"),
        "aggregation_type": ("reducer", "aligner", "aggregation_type"),
        "provider": ("provider",),
    },
    required_canonical_fields=frozenset(
        {
            "provider_resource_id",
            "metric_name",
            "metric_value",
            "unit",
            "measured_at",
        }
    ),
    signature_headers=frozenset(
        {
            "metric.type",
            "interval.end_time",
            "resource.labels.instance_id",
            "aligner",
        }
    ),
    raw_payload_columns=("metric.type", "aligner", "reducer", "unit"),
    metric_name_map={
        "compute.googleapis.com/instance/cpu/utilization": "cpu_utilization",
        "cpu_utilization": "cpu_utilization",
        "agent.googleapis.com/memory/percent_used": "memory_utilization",
        "memory_utilization": "memory_utilization",
        "compute.googleapis.com/instance/network/received_bytes_count": "network_in_bytes",
        "compute.googleapis.com/instance/network/sent_bytes_count": "network_out_bytes",
        "network_in_bytes": "network_in_bytes",
        "network_out_bytes": "network_out_bytes",
        "storage_used_bytes": "storage_used_bytes",
    },
    unit_map={
        "10^2.%": "percent",
        "ratio": "percent",
        "%": "percent",
        "percent": "percent",
        "by": "bytes",
        "bytes": "bytes",
        "by/s": "bytes_per_second",
        "bytes_per_second": "bytes_per_second",
        "1": "count",
        "count": "count",
    },
    aggregation_type_map={
        "align_mean": "average",
        "reduce_mean": "average",
        "average": "average",
        "align_max": "maximum",
        "reduce_max": "maximum",
        "maximum": "maximum",
        "align_min": "minimum",
        "reduce_min": "minimum",
        "minimum": "minimum",
        "align_sum": "sum",
        "reduce_sum": "sum",
        "sum": "sum",
        "align_percentile_95": "p95",
        "p95": "p95",
        "sample": "sample",
    },
    ratio_units=frozenset({"10^2.%", "ratio"}),
)
