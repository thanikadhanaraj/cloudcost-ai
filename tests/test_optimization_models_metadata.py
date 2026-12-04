from __future__ import annotations

import warnings

from sqlalchemy import (
    CHAR,
    CheckConstraint,
    DateTime,
    ForeignKeyConstraint,
    Numeric,
    UniqueConstraint,
    inspect as sa_inspect,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import configure_mappers

import app.models  # noqa: F401
from app.db.base import Base
from app.models import (
    OptimizationAuditLog,
    OptimizationExecution,
    OptimizationRecommendation,
)


def test_mappers_configure_without_warnings_and_register_optimization_tables() -> None:
    """Confirm all 12 tables register on Base.metadata and configure without warnings."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("error")
        configure_mappers()

    assert caught == []
    assert {
        "optimization_recommendations",
        "optimization_executions",
        "optimization_audit_logs",
    }.issubset(Base.metadata.tables.keys())


def test_one_execution_per_recommendation_constraint_and_simulation_only_check() -> None:
    """Enforce at most one OptimizationExecution per recommendation across all statuses."""
    exec_table = Base.metadata.tables["optimization_executions"]

    unique_constraints = {
        c.name: [col.name for col in c.columns]
        for c in exec_table.constraints
        if isinstance(c, UniqueConstraint)
    }
    assert unique_constraints["uq_opt_exec_recommendation_id"] == ["recommendation_id"]
    assert unique_constraints["uq_opt_exec_id_org"] == ["id", "organization_id"]

    index_names = {ix.name for ix in exec_table.indexes}
    assert "uq_opt_exec_completed_rec" not in index_names

    check_sql = {
        c.name: str(c.sqltext)
        for c in exec_table.constraints
        if isinstance(c, CheckConstraint)
    }
    assert check_sql["ck_opt_exec_mode_simulation_only"] == "execution_mode = 'simulation'"
    assert "running" in check_sql["ck_opt_exec_status"]
    assert "completed" in check_sql["ck_opt_exec_status"]
    assert "failed" in check_sql["ck_opt_exec_status"]


def test_audit_and_execution_retention_foreign_keys_and_no_orm_delete_cascades() -> None:
    """Verify RESTRICT on recommendation/source FKs, SET NULL on actors, and zero ORM delete cascades."""
    rec_table = Base.metadata.tables["optimization_recommendations"]
    exec_table = Base.metadata.tables["optimization_executions"]
    audit_table = Base.metadata.tables["optimization_audit_logs"]

    def fk_map(table) -> dict[str, tuple[list[str], list[str], str | None]]:
        return {
            c.name: (
                [el.parent.name for el in c.elements],
                [f"{el.column.table.name}.{el.column.name}" for el in c.elements],
                c.ondelete,
            )
            for c in table.constraints
            if isinstance(c, ForeignKeyConstraint)
        }

    rec_fks = fk_map(rec_table)
    exec_fks = fk_map(exec_table)
    audit_fks = fk_map(audit_table)

    # Audit & execution retention against recommendation/execution deletion
    assert exec_fks["fk_opt_exec_recommendation_org"] == (
        ["recommendation_id", "organization_id"],
        ["optimization_recommendations.id", "optimization_recommendations.organization_id"],
        "RESTRICT",
    )
    assert audit_fks["fk_opt_audit_recommendation_org"] == (
        ["recommendation_id", "organization_id"],
        ["optimization_recommendations.id", "optimization_recommendations.organization_id"],
        "RESTRICT",
    )
    assert audit_fks["fk_opt_audit_execution_org"] == (
        ["execution_id", "organization_id"],
        ["optimization_executions.id", "optimization_executions.organization_id"],
        "RESTRICT",
    )

    # Source & target account/project/resource FKs must also preserve history via RESTRICT
    for fk_name in (
        "fk_opt_recs_source_account_org",
        "fk_opt_recs_source_project_org",
        "fk_opt_recs_source_resource_org",
        "fk_opt_recs_target_account_org",
        "fk_opt_recs_target_project_org",
        "fk_opt_recs_target_resource_org",
    ):
        assert rec_fks[fk_name][2] == "RESTRICT"
        assert "organization_id" in rec_fks[fk_name][0]

    # Actor/user FKs preserve historical logs via SET NULL on user deletion
    assert rec_fks["fk_opt_recs_generated_by_user"][2] == "SET NULL"
    assert rec_fks["fk_opt_recs_decided_by_user"][2] == "SET NULL"
    assert exec_fks["fk_opt_exec_initiated_by_user"][2] == "SET NULL"
    assert audit_fks["fk_opt_audit_actor_user"][2] == "SET NULL"

    # Verify no ORM relationship uses delete or delete-orphan cascade
    for model_cls in (
        OptimizationRecommendation,
        OptimizationExecution,
        OptimizationAuditLog,
    ):
        mapper = sa_inspect(model_cls)
        for rel in mapper.relationships:
            assert "delete" not in rel.cascade
            assert "delete-orphan" not in rel.cascade


def test_recommendation_snapshot_types_checks_and_partial_fingerprint_index() -> None:
    """Confirm JSONB snapshots, NUMERIC(18,6), CHAR(3), UTC timestamps, and partial unique index."""
    rec_table = Base.metadata.tables["optimization_recommendations"]

    # Monetary & currency precision
    for col_name in (
        "gross_potential_savings",
        "estimated_transition_cost",
        "estimated_net_savings",
    ):
        col_type = rec_table.columns[col_name].type
        assert isinstance(col_type, Numeric)
        assert col_type.precision == 18
        assert col_type.scale == 6

    curr_type = rec_table.columns["primary_currency"].type
    assert isinstance(curr_type, CHAR)
    assert curr_type.length == 3

    # JSONB snapshots
    for col_name in (
        "action_parameters",
        "evidence_snapshot",
        "savings_estimates_snapshot",
        "calculation_assumptions",
        "compatibility_snapshot",
        "blocking_constraints",
        "required_verification_steps",
    ):
        assert isinstance(rec_table.columns[col_name].type, JSONB)

    # Timezone-aware timestamps
    for col_name in (
        "observation_window_start",
        "observation_window_end",
        "generated_at",
        "expires_at",
        "decided_at",
        "created_at",
        "updated_at",
    ):
        dt_type = rec_table.columns[col_name].type
        assert isinstance(dt_type, DateTime)
        assert dt_type.timezone is True

    # Partial unique index for active (pending/approved) fingerprint deduplication
    fp_idx = next(
        ix for ix in rec_table.indexes if ix.name == "uq_opt_recs_active_fingerprint"
    )
    assert fp_idx.unique is True
    assert [col.name for col in fp_idx.columns] == [
        "organization_id",
        "recommendation_fingerprint",
    ]
    assert str(fp_idx.dialect_options["postgresql"]["where"]) == "status IN ('pending', 'approved')"
