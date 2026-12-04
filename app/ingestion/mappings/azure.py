from app.ingestion.mappings.base import ProviderMappingProfile

AZURE_BILLING_PROFILE = ProviderMappingProfile(
    provider="azure",
    data_type="billing",
    field_candidates={
        "provider_resource_id": ("ResourceId", "provider_resource_id"),
        "provider_service": (
            "MeterCategory",
            "ConsumedService",
            "provider_service",
        ),
        "region": ("ResourceLocation", "region"),
        "billing_period_start": ("BillingPeriodStartDate", "billing_period_start"),
        "billing_period_end": ("BillingPeriodEndDate", "billing_period_end"),
        "usage_start_at": ("UsageStartDate", "Date", "usage_start_at"),
        "usage_end_at": ("UsageEndDate", "usage_end_at"),
        "usage_type": ("MeterSubCategory", "MeterName", "usage_type"),
        "usage_quantity": ("Quantity", "usage_quantity"),
        "usage_unit": ("UnitOfMeasure", "usage_unit"),
        "cost_amount": ("CostInBillingCurrency", "PreTaxCost", "cost_amount"),
        "currency": ("BillingCurrencyCode", "currency"),
        "pricing_model": ("PricingModel", "pricing_model"),
        "source_line_item_id": ("LineItemId", "source_line_item_id"),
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
            "CostInBillingCurrency",
            "BillingCurrencyCode",
            "MeterCategory",
            "BillingPeriodStartDate",
        }
    ),
    raw_payload_columns=(
        "ChargeType",
        "MeterId",
        "MeterSubCategory",
        "MeterName",
        "ResourceGroup",
    ),
    pricing_model_map={
        "ondemand": "on_demand",
        "on_demand": "on_demand",
        "reservation": "reserved",
        "reserved": "reserved",
        "spot": "spot",
        "savingsplan": "savings_plan",
        "savings_plan": "savings_plan",
    },
    unit_map={
        "hours": "hours",
        "1 hour": "hours",
        "gb/month": "gb_month",
        "gb_month": "gb_month",
        "bytes": "bytes",
        "unit": "unit",
    },
)

AZURE_UTILIZATION_PROFILE = ProviderMappingProfile(
    provider="azure",
    data_type="utilization",
    field_candidates={
        "provider_resource_id": ("ResourceId", "provider_resource_id"),
        "metric_name": ("MetricName", "metric_name"),
        "metric_value": ("Average", "Maximum", "Minimum", "Total", "metric_value"),
        "unit": ("Unit", "unit"),
        "measured_at": ("TimeGenerated", "Timestamp", "measured_at"),
        "window_start_at": ("window_start_at",),
        "window_end_at": ("window_end_at",),
        "aggregation_type": ("AggregationType", "aggregation_type"),
        "time_grain": ("TimeGrain",),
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
    signature_headers=frozenset({"TimeGenerated", "TimeGrain", "AggregationType"}),
    raw_payload_columns=("TimeGrain", "MetricName", "ResourceGroup"),
    metric_name_map={
        "percentage cpu": "cpu_utilization",
        "cpu_utilization": "cpu_utilization",
        "available memory bytes": "memory_available_bytes",
        "memory_utilization": "memory_utilization",
        "network in total": "network_in_bytes",
        "network out total": "network_out_bytes",
        "network_in_bytes": "network_in_bytes",
        "network_out_bytes": "network_out_bytes",
        "storage_used_bytes": "storage_used_bytes",
    },
    unit_map={
        "percent": "percent",
        "%": "percent",
        "bytes": "bytes",
        "bytespersecond": "bytes_per_second",
        "bytes_per_second": "bytes_per_second",
        "count": "count",
    },
    aggregation_type_map={
        "average": "average",
        "maximum": "maximum",
        "minimum": "minimum",
        "total": "sum",
        "sum": "sum",
        "p95": "p95",
        "sample": "sample",
    },
)
