"""CLI helper to generate deterministic synthetic ticketdesk datasets."""

from __future__ import annotations

import argparse
from pathlib import Path

from ticketdesk.datagen import generate_synthetic_batch, write_records_csv


def main() -> int:
    """Generate synthetic customers and tickets CSV files."""
    parser = argparse.ArgumentParser(description="Generate synthetic ticketdesk datasets.")
    parser.add_argument("--seed", type=int, default=302, help="PRNG seed.")
    parser.add_argument("--tickets", type=int, default=100, help="Number of tickets.")
    parser.add_argument("--customers", type=int, default=25, help="Number of customers.")
    parser.add_argument("--agents", type=int, default=8, help="Number of support agents.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/generated"),
        help="Destination directory for generated CSVs.",
    )
    parser.add_argument(
        "--prefix",
        type=str,
        default="",
        help="Optional filename prefix (e.g., '' or 'sample_').",
    )
    args = parser.parse_args()

    batch = generate_synthetic_batch(
        seed=args.seed,
        ticket_count=args.tickets,
        customer_count=args.customers,
        agent_count=args.agents,
    )
    customers_name = (
        "customers_sample.csv" if args.prefix == "sample" else f"{args.prefix}customers.csv"
    )
    tickets_name = "tickets_sample.csv" if args.prefix == "sample" else f"{args.prefix}tickets.csv"
    write_records_csv(batch.customers, args.output_dir / customers_name)
    write_records_csv(batch.tickets, args.output_dir / tickets_name)
    print(
        f"Wrote {len(batch.customers)} customers and {len(batch.tickets)} tickets "
        f"to {args.output_dir} (seed={args.seed})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
