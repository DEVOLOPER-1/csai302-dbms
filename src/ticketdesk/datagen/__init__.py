"""Deterministic seeded synthetic data generators for ticketdesk workloads."""

from __future__ import annotations

import csv
import random
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dbcore.types import Record
from ticketdesk.schema import GENERIC_PROFILE, DomainProfile

BASE_EPOCH = datetime(2026, 9, 1, 8, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class SyntheticBatch:
    """Container for deterministically generated synthetic ticketdesk tables."""

    seed: int
    profile_name: str
    customers: list[Record]
    support_agents: list[Record]
    tickets: list[Record]
    ticket_events: list[Record]


def generate_synthetic_batch(
    *,
    seed: int = 302,
    ticket_count: int = 100,
    customer_count: int = 25,
    agent_count: int = 8,
    profile: DomainProfile = GENERIC_PROFILE,
) -> SyntheticBatch:
    """Generate deterministic synthetic customers, support agents, tickets, and events."""
    rng = random.Random(seed)
    customers = _generate_customers(rng, customer_count, profile)
    agents = _generate_agents(rng, agent_count, profile)
    tickets, events = _generate_tickets_and_events(
        rng,
        ticket_count=ticket_count,
        customers=customers,
        agents=agents,
        profile=profile,
    )
    return SyntheticBatch(
        seed=seed,
        profile_name=profile.name,
        customers=customers,
        support_agents=agents,
        tickets=tickets,
        ticket_events=events,
    )


def _generate_customers(
    rng: random.Random,
    count: int,
    profile: DomainProfile,
) -> list[Record]:
    rows: list[Record] = []
    for idx in range(1, count + 1):
        created = BASE_EPOCH - timedelta(days=rng.randint(1, 180))
        rows.append(
            {
                "customer_id": f"C-{idx:04d}",
                "full_name": f"Customer {idx:04d}",
                "region": rng.choice(profile.regions),
                "tier": rng.choice(profile.customer_tiers),
                "created_at": created.isoformat(),
            }
        )
    return rows


def _generate_agents(
    rng: random.Random,
    count: int,
    profile: DomainProfile,
) -> list[Record]:
    rows: list[Record] = []
    for idx in range(1, count + 1):
        rows.append(
            {
                "agent_id": f"A-{idx:03d}",
                "display_name": f"Agent {idx:03d}",
                "team": rng.choice(profile.categories),
                "region": rng.choice(profile.regions),
            }
        )
    return rows


def _generate_tickets_and_events(
    rng: random.Random,
    *,
    ticket_count: int,
    customers: Sequence[Record],
    agents: Sequence[Record],
    profile: DomainProfile,
) -> tuple[list[Record], list[Record]]:
    tickets: list[Record] = []
    events: list[Record] = []
    event_counter = 1

    for idx in range(1, ticket_count + 1):
        customer = rng.choice(customers)
        category = rng.choice(profile.categories)
        priority = rng.choices(profile.priorities, weights=(35, 35, 20, 10), k=1)[0]
        status = rng.choices(profile.statuses, weights=(40, 25, 15, 20), k=1)[0]
        templates = profile.subject_templates.get(category, ("General support request",))
        subject = rng.choice(templates)
        created_at = BASE_EPOCH + timedelta(minutes=rng.randint(0, 60 * 24 * 30))
        updated_at = created_at + timedelta(minutes=rng.randint(5, 720))

        assigned_agent_id: str | None = None
        if status != "open" and agents:
            assigned_agent_id = str(rng.choice(agents)["agent_id"])

        ticket_id = f"T-{idx:05d}"
        tickets.append(
            {
                "ticket_id": ticket_id,
                "customer_id": customer["customer_id"],
                "assigned_agent_id": assigned_agent_id,
                "category": category,
                "priority": priority,
                "status": status,
                "subject": subject,
                "created_at": created_at.isoformat(),
                "updated_at": updated_at.isoformat(),
            }
        )
        events.append(
            {
                "event_id": f"E-{event_counter:06d}",
                "ticket_id": ticket_id,
                "event_type": "created",
                "actor_id": customer["customer_id"],
                "payload_summary": f"Ticket opened in category {category}",
                "created_at": created_at.isoformat(),
            }
        )
        event_counter += 1
        if assigned_agent_id is not None:
            events.append(
                {
                    "event_id": f"E-{event_counter:06d}",
                    "ticket_id": ticket_id,
                    "event_type": f"status_{status}",
                    "actor_id": assigned_agent_id,
                    "payload_summary": f"Assigned to {assigned_agent_id} with status {status}",
                    "created_at": updated_at.isoformat(),
                }
            )
            event_counter += 1

    return tickets, events


def write_records_csv(records: Sequence[Record], output_path: Path) -> None:
    """Write a sequence of uniform dictionary records to a CSV file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if not records:
        output_path.write_text("", encoding="utf-8")
        return
    fieldnames = list(records[0].keys())
    with output_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in records:
            writer.writerow(row)


__all__ = ["SyntheticBatch", "generate_synthetic_batch", "write_records_csv"]
