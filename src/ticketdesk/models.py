"""SQLAlchemy models for the EVA tables, stored in dbcore through ``dbcore://``.

The models mirror ``ticketdesk.schema``. Relationships such as ``Ticket.customer_id``
are plain columns, because the dbcore catalog has no foreign keys.
"""

from __future__ import annotations

from pathlib import Path

from alembic.autogenerate import produce_migrations
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.operations.ops import CreateTableOp
from sqlalchemy import URL, Engine, Text, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from dbcore.sqlalchemy_dialect import Timestamp


class Base(DeclarativeBase):
    """Declarative base whose string columns are unbounded TEXT."""

    type_annotation_map = {str: Text}


class Customer(Base):
    __tablename__ = "customers"

    customer_id: Mapped[str] = mapped_column(primary_key=True)
    primary_channel: Mapped[str]
    primary_language: Mapped[str]
    first_seen_at: Mapped[str] = mapped_column(Timestamp)


class Ticket(Base):
    __tablename__ = "tickets"

    ticket_id: Mapped[str] = mapped_column(primary_key=True)
    created_at: Mapped[str] = mapped_column(Timestamp)
    channel: Mapped[str]
    customer_id: Mapped[str]
    language: Mapped[str]
    subject: Mapped[str]
    message: Mapped[str]
    product: Mapped[str]
    priority: Mapped[str]


class TicketLabel(Base):
    __tablename__ = "ticket_labels"

    ticket_id: Mapped[str] = mapped_column(primary_key=True)
    intent: Mapped[str]
    sentiment: Mapped[str]
    category: Mapped[str]
    resolution_time_hours: Mapped[float]
    is_escalated: Mapped[bool]


class TicketEvent(Base):
    __tablename__ = "ticket_events"

    event_id: Mapped[str] = mapped_column(primary_key=True)
    ticket_id: Mapped[str]
    stage: Mapped[str]
    actor: Mapped[str]
    payload_summary: Mapped[str]
    created_at: Mapped[str] = mapped_column(Timestamp)


class KbDocument(Base):
    __tablename__ = "kb_documents"

    article_id: Mapped[str] = mapped_column(primary_key=True)
    title: Mapped[str]
    tags: Mapped[str]
    body_object_id: Mapped[str]


class AgentAction(Base):
    __tablename__ = "agent_actions"

    action_id: Mapped[str] = mapped_column(primary_key=True)
    ticket_id: Mapped[str]
    action_type: Mapped[str]
    category: Mapped[str]
    cited_article_id: Mapped[str | None]
    confidence: Mapped[float]
    needs_human_review: Mapped[bool]
    rationale: Mapped[str]
    created_at: Mapped[str] = mapped_column(Timestamp)


def open_engine(data_dir: Path | str) -> Engine:
    """Create an engine for a dbcore data directory."""
    return create_engine(URL.create("dbcore", database=str(Path(data_dir).resolve())))


def migrate(engine: Engine) -> list[str]:
    """Create missing EVA tables with Alembic, atomically; return their names.

    Alembic compares the models with the live catalog, so repeated calls do nothing.
    Tables that do not belong to the models are ignored. A changed model raises
    NotImplementedError, because dbcore cannot alter existing tables.
    """
    with engine.begin() as connection:
        context = MigrationContext.configure(
            connection,
            opts={
                "include_name": lambda name, kind, parents: (
                    kind != "table" or name in Base.metadata.tables
                )
            },
        )
        script = produce_migrations(context, Base.metadata)
        upgrade = script.upgrade_ops
        pending = list(upgrade.ops) if upgrade is not None else []
        operations = Operations(context)
        created: list[str] = []
        for operation in pending:
            if not isinstance(operation, CreateTableOp):
                raise NotImplementedError("dbcore cannot alter existing tables")
            operations.invoke(operation)
            created.append(operation.table_name)
        return created


__all__ = [
    "AgentAction",
    "Base",
    "Customer",
    "KbDocument",
    "Ticket",
    "TicketEvent",
    "TicketLabel",
    "migrate",
    "open_engine",
]
