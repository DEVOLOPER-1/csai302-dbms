"""Domain-neutral support-ticket schemas and swappable domain profiles."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.types import ColumnType


@dataclass(frozen=True)
class DomainProfile:
    """Industry-specific vocabulary isolated from core table definitions."""

    name: str
    categories: tuple[str, ...]
    priorities: tuple[str, ...]
    statuses: tuple[str, ...]
    regions: tuple[str, ...]
    customer_tiers: tuple[str, ...]
    action_types: tuple[str, ...]
    subject_templates: Mapping[str, tuple[str, ...]]


GENERIC_PROFILE = DomainProfile(
    name="generic",
    categories=("access", "billing", "outage", "account"),
    priorities=("low", "medium", "high", "urgent"),
    statuses=("open", "in_progress", "escalated", "closed"),
    regions=("eu-west", "us-east", "mena", "apac"),
    customer_tiers=("standard", "business", "enterprise"),
    action_types=("reply", "escalate", "reassign", "close"),
    subject_templates={
        "access": (
            "Password reset link expired",
            "SSO login failing after credential update",
            "Two-factor token rejected on portal login",
        ),
        "billing": (
            "Duplicate invoice charge on monthly statement",
            "Tax exemption certificate not applied",
            "Subscription tier mismatch after renewal",
        ),
        "outage": (
            "Intermittent gateway timeout in primary region",
            "API endpoint returning HTTP 503",
            "Webhook delivery delayed beyond SLA",
        ),
        "account": (
            "Transfer workspace ownership to new administrator",
            "Update primary billing contact email",
            "Audit log export permission request",
        ),
    },
)

CUSTOMERS_SCHEMA = TableSchema(
    name="customers",
    primary_key="customer_id",
    columns=(
        ColumnDef("customer_id", ColumnType.TEXT),
        ColumnDef("full_name", ColumnType.TEXT),
        ColumnDef("region", ColumnType.TEXT),
        ColumnDef("tier", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
    ),
)

SUPPORT_AGENTS_SCHEMA = TableSchema(
    name="support_agents",
    primary_key="agent_id",
    columns=(
        ColumnDef("agent_id", ColumnType.TEXT),
        ColumnDef("display_name", ColumnType.TEXT),
        ColumnDef("team", ColumnType.TEXT),
        ColumnDef("region", ColumnType.TEXT),
    ),
)

TICKETS_SCHEMA = TableSchema(
    name="tickets",
    primary_key="ticket_id",
    columns=(
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("customer_id", ColumnType.TEXT),
        ColumnDef("assigned_agent_id", ColumnType.TEXT, nullable=True),
        ColumnDef("category", ColumnType.TEXT),
        ColumnDef("priority", ColumnType.TEXT),
        ColumnDef("status", ColumnType.TEXT),
        ColumnDef("subject", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
        ColumnDef("updated_at", ColumnType.TIMESTAMP),
    ),
)

TICKET_EVENTS_SCHEMA = TableSchema(
    name="ticket_events",
    primary_key="event_id",
    columns=(
        ColumnDef("event_id", ColumnType.TEXT),
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("event_type", ColumnType.TEXT),
        ColumnDef("actor_id", ColumnType.TEXT),
        ColumnDef("payload_summary", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
    ),
)

KB_DOCUMENTS_SCHEMA = TableSchema(
    name="kb_documents",
    primary_key="doc_id",
    columns=(
        ColumnDef("doc_id", ColumnType.TEXT),
        ColumnDef("title", ColumnType.TEXT),
        ColumnDef("category", ColumnType.TEXT),
        ColumnDef("body_object_id", ColumnType.TEXT),
        ColumnDef("updated_at", ColumnType.TIMESTAMP),
    ),
)

AGENT_ACTIONS_SCHEMA = TableSchema(
    name="agent_actions",
    primary_key="action_id",
    columns=(
        ColumnDef("action_id", ColumnType.TEXT),
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("action_type", ColumnType.TEXT),
        ColumnDef("kb_doc_id", ColumnType.TEXT, nullable=True),
        ColumnDef("rationale", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
    ),
)

ALL_SCHEMAS: tuple[TableSchema, ...] = (
    CUSTOMERS_SCHEMA,
    SUPPORT_AGENTS_SCHEMA,
    TICKETS_SCHEMA,
    TICKET_EVENTS_SCHEMA,
    KB_DOCUMENTS_SCHEMA,
    AGENT_ACTIONS_SCHEMA,
)
