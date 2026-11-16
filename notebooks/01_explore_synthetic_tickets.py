import marimo

__generated_with = "0.11.0"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo
    import matplotlib.pyplot as plt
    import polars as pl

    from ticketdesk.datagen import generate_synthetic_batch

    return generate_synthetic_batch, mo, pl, plt


@app.cell
def _(generate_synthetic_batch, pl):
    batch = generate_synthetic_batch(seed=302, ticket_count=200, customer_count=40, agent_count=10)
    tickets_df = pl.DataFrame(batch.tickets)
    tickets_df.head(5)
    return batch, tickets_df


@app.cell
def _(mo, pl, tickets_df):
    category_counts = (
        tickets_df.group_by("category").agg(pl.len().alias("tickets")).sort("category")
    )
    priority_counts = (
        tickets_df.group_by("priority").agg(pl.len().alias("tickets")).sort("priority")
    )
    status_counts = tickets_df.group_by("status").agg(pl.len().alias("tickets")).sort("status")
    mo.vstack(
        [
            mo.md("## Synthetic ticket batch summary (seed=302, n=200)"),
            mo.hstack([category_counts, priority_counts, status_counts]),
        ]
    )
    return category_counts, priority_counts, status_counts


@app.cell
def _(pl, plt, tickets_df):
    grouped = (
        tickets_df.group_by(["category", "priority"])
        .agg(pl.len().alias("count"))
        .sort(["category", "priority"])
    )
    categories = sorted(tickets_df["category"].unique().to_list())
    priorities = ["low", "medium", "high", "urgent"]

    counts_map = {
        (row["category"], row["priority"]): row["count"] for row in grouped.iter_rows(named=True)
    }

    fig, ax = plt.subplots(figsize=(7, 4))
    width = 0.18
    x_positions = list(range(len(categories)))

    for idx, prio in enumerate(priorities):
        offsets = [x + (idx - 1.5) * width for x in x_positions]
        heights = [counts_map.get((cat, prio), 0) for cat in categories]
        ax.bar(offsets, heights, width=width, label=prio)

    ax.set_xticks(x_positions)
    ax.set_xticklabels(categories)
    ax.set_ylabel("Ticket count")
    ax.set_title("Synthetic tickets by category and priority (seed=302)")
    ax.legend(title="Priority")
    fig.tight_layout()
    fig
    return (
        ax,
        categories,
        counts_map,
        fig,
        grouped,
        idx,
        offsets,
        prio,
        priorities,
        width,
        x_positions,
    )


if __name__ == "__main__":
    app.run()
