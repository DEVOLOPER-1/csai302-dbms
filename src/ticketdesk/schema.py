"""Domain-neutral support-ticket schemas and swappable domain profiles."""

from __future__ import annotations

from dataclasses import dataclass

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.types import ColumnType


@dataclass(frozen=True)
class DomainProfile:
    """Domain-specific vocabulary isolated from core table definitions."""

    name: str
    categories: tuple[str, ...]
    priorities: tuple[str, ...]
    channels: tuple[str, ...]
    products: tuple[str, ...]
    languages: tuple[str, ...]
    action_types: tuple[str, ...]


EVA_PROFILE = DomainProfile(
    name="eva-retail",
    categories=("billing", "product", "account", "marketing", "logistics"),
    priorities=("low", "normal", "high"),
    channels=("email", "webform", "call_center", "whatsapp"),
    products=("shampoo", "gift_box", "lipstick", "foundation", "perfume", "serum"),
    languages=("ar", "en"),
    action_types=("reply", "escalate", "duplicate_skip", "terminate"),
)

GENERIC_PROFILE = DomainProfile(
    name="generic",
    categories=EVA_PROFILE.categories,
    priorities=EVA_PROFILE.priorities,
    channels=EVA_PROFILE.channels,
    products=EVA_PROFILE.products,
    languages=EVA_PROFILE.languages,
    action_types=EVA_PROFILE.action_types,
)

CUSTOMERS_SCHEMA = TableSchema(
    name="customers",
    primary_key="customer_id",
    columns=(
        ColumnDef("customer_id", ColumnType.TEXT),
        ColumnDef("primary_channel", ColumnType.TEXT),
        ColumnDef("primary_language", ColumnType.TEXT),
        ColumnDef("first_seen_at", ColumnType.TIMESTAMP),
    ),
)

TICKETS_SCHEMA = TableSchema(
    name="tickets",
    primary_key="ticket_id",
    columns=(
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
        ColumnDef("channel", ColumnType.TEXT),
        ColumnDef("customer_id", ColumnType.TEXT),
        ColumnDef("language", ColumnType.TEXT),
        ColumnDef("subject", ColumnType.TEXT),
        ColumnDef("message", ColumnType.TEXT),
        ColumnDef("product", ColumnType.TEXT),
        ColumnDef("priority", ColumnType.TEXT),
    ),
)

TICKET_LABELS_SCHEMA = TableSchema(
    name="ticket_labels",
    primary_key="ticket_id",
    columns=(
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("intent", ColumnType.TEXT),
        ColumnDef("sentiment", ColumnType.TEXT),
        ColumnDef("category", ColumnType.TEXT),
        ColumnDef("resolution_time_hours", ColumnType.FLOAT),
        ColumnDef("is_escalated", ColumnType.BOOL),
    ),
)

TICKET_EVENTS_SCHEMA = TableSchema(
    name="ticket_events",
    primary_key="event_id",
    columns=(
        ColumnDef("event_id", ColumnType.TEXT),
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("stage", ColumnType.TEXT),
        ColumnDef("actor", ColumnType.TEXT),
        ColumnDef("payload_summary", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
    ),
)

KB_DOCUMENTS_SCHEMA = TableSchema(
    name="kb_documents",
    primary_key="article_id",
    columns=(
        ColumnDef("article_id", ColumnType.TEXT),
        ColumnDef("title", ColumnType.TEXT),
        ColumnDef("tags", ColumnType.TEXT),
        ColumnDef("body_object_id", ColumnType.TEXT),
    ),
)

AGENT_ACTIONS_SCHEMA = TableSchema(
    name="agent_actions",
    primary_key="action_id",
    columns=(
        ColumnDef("action_id", ColumnType.TEXT),
        ColumnDef("ticket_id", ColumnType.TEXT),
        ColumnDef("action_type", ColumnType.TEXT),
        ColumnDef("category", ColumnType.TEXT),
        ColumnDef("cited_article_id", ColumnType.TEXT, nullable=True),
        ColumnDef("confidence", ColumnType.FLOAT),
        ColumnDef("needs_human_review", ColumnType.BOOL),
        ColumnDef("rationale", ColumnType.TEXT),
        ColumnDef("created_at", ColumnType.TIMESTAMP),
    ),
)

ALL_SCHEMAS: tuple[TableSchema, ...] = (
    CUSTOMERS_SCHEMA,
    TICKETS_SCHEMA,
    TICKET_LABELS_SCHEMA,
    TICKET_EVENTS_SCHEMA,
    KB_DOCUMENTS_SCHEMA,
    AGENT_ACTIONS_SCHEMA,
)
