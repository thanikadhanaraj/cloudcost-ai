from app.ingestion.mappings.base import ProviderMappingProfile

AWS_BILLING_PROFILE = ProviderMappingProfile(
    provider="aws",
    data_type="billing",
    field_candidates={
        "provider_resource_id": ("lineItem/ResourceId", "provider_resource_id"),
        "provider_service": (
            "lineItem/ProductCode",
            "product/ProductName",
            "provider_service",
        ),
        "region": ("product/region", "product/location", "region"),
        "billing_period_start": (
            "bill/BillingPeriodStartDate",
            "billing_period_start",
        ),
        "billing_period_end": ("bill/BillingPeriodEndDate", "billing_period_end"),
        "usage_start_at": ("lineItem/UsageStartDate", "usage_start_at"),
        "usage_end_at": ("lineItem/UsageEndDate", "usage_end_at"),
        "usage_type": ("lineItem/UsageType", "usage_type"),
        "usage_quantity": ("lineItem/UsageAmount", "usage_quantity"),
        "usage_unit": ("pricing/unit", "usage_unit"),
        "cost_amount": ("lineItem/UnblendedCost", "cost_amount"),
        "currency": ("lineItem/CurrencyCode", "currency"),
        "pricing_model": ("pricing/term", "pricing_model"),
        "source_line_item_id": ("identity/LineItemId", "source_line_item_id"),
        "provider": ("provider",),
    },
    required_canonical_fields=frozenset(
        {
            "provider_service",
            "billing_period_start",
            "billing_period_end",
            "cost_amount",
            "currency",
        }
    ),
    signature_headers=frozenset(
        {
            "lineItem/UnblendedCost",
            "bill/BillingPeriodStartDate",
            "lineItem/ProductCode",
            "identity/LineItemId",
        }
    ),
    raw_payload_columns=(
        "lineItem/LineItemType",
        "product/instanceType",
        "bill/InvoiceId",
        "lineItem/Operation",
    ),
    pricing_model_map={
        "ondemand": "on_demand",
        "on_demand": "on_demand",
        "on-demand": "on_demand",
        "reserved": "reserved",
        "savingsplan": "savings_plan",
        "savings_plan": "savings_plan",
        "spot": "spot",
    },
    unit_map={
        "hrs": "hours",
        "hour": "hours",
        "hours": "hours",
        "gb-mo": "gb_month",
        "gb_month": "gb_month",
        "bytes": "bytes",
        "requests": "requests",
        "unit": "unit",
    },
)

AWS_UTILIZATION_PROFILE = ProviderMappingProfile(
    provider="aws",
    data_type="utilization",
    field_candidates={
        "provider_resource_id": (
            "InstanceId",
            "DBInstanceIdentifier",
            "ResourceId",
            "provider_resource_id",
        ),
        "metric_name": ("MetricName", "metric_name"),
        "metric_value": ("Average", "Maximum", "Minimum", "Sum", "Value", "metric_value"),
        "unit": ("Unit", "unit"),
        "measured_at": ("Timestamp", "measured_at"),
        "window_start_at": ("window_start_at",),
        "window_end_at": ("window_end_at",),
        "aggregation_type": ("Statistic", "aggregation_type"),
        "period_seconds": ("Period",),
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
    signature_headers=frozenset({"InstanceId", "DBInstanceIdentifier", "Namespace"}),
    raw_payload_columns=("Namespace", "Period", "MetricName"),
    metric_name_map={
        "cpuutilization": "cpu_utilization",
        "cpu_utilization": "cpu_utilization",
        "memoryutilization": "memory_utilization",
        "memory_utilization": "memory_utilization",
        "networkin": "network_in_bytes",
        "network_in_bytes": "network_in_bytes",
        "networkout": "network_out_bytes",
        "network_out_bytes": "network_out_bytes",
        "diskreadops": "disk_read_ops",
        "diskwriteops": "disk_write_ops",
        "freestoragespace": "free_storage_bytes",
        "storage_used_bytes": "storage_used_bytes",
    },
    unit_map={
        "percent": "percent",
        "%": "percent",
        "bytes": "bytes",
        "bytes/second": "bytes_per_second",
        "bytes_per_second": "bytes_per_second",
        "count": "count",
        "count/second": "count_per_second",
    },
    aggregation_type_map={
        "average": "average",
        "maximum": "maximum",
        "minimum": "minimum",
        "sum": "sum",
        "samplecount": "sample",
        "sample": "sample",
        "p95": "p95",
    },
)
