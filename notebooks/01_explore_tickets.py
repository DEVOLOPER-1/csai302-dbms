import marimo

__generated_with = "0.11.0"
app = marimo.App(width="medium")


@app.cell
def _():
    from pathlib import Path

    import marimo as mo
    import matplotlib.pyplot as plt
    import polars as pl

    return Path, mo, pl, plt


@app.cell
def _(Path, mo, pl):
    samples_dir = Path("data/samples")
    tickets_path = samples_dir / "tickets.csv"
    labeled_path = samples_dir / "tickets_labeled.csv"
    kb_path = samples_dir / "kb_articles.jsonl"

    tickets_df = pl.read_csv(tickets_path) if tickets_path.exists() else None
    labeled_df = pl.read_csv(labeled_path) if labeled_path.exists() else None
    kb_df = pl.read_ndjson(kb_path) if kb_path.exists() else None

    if tickets_df is not None and labeled_df is not None:
        joined_df = tickets_df.join(labeled_df, on="ticket_id", how="inner")
        kb_count = kb_df.height if kb_df is not None else 0
        summary = mo.md(
            f"Loaded `{tickets_df.height}` tickets, `{labeled_df.height}` labeled tickets "
            f"(`{joined_df.height}` joined rows), and `{kb_count}` KB articles."
        )
    else:
        joined_df = None
        summary = mo.md("Missing `data/samples/tickets.csv` or `tickets_labeled.csv`.")
    summary
    return joined_df, kb_df, labeled_df, summary, tickets_df


@app.cell
def _(joined_df, mo, pl, tickets_df):
    if tickets_df is None:
        table_view = mo.md("No ticket dataset loaded yet.")
    else:
        by_channel = tickets_df.group_by("channel").agg(pl.len().alias("tickets")).sort("channel")
        by_language = (
            tickets_df.group_by("language").agg(pl.len().alias("tickets")).sort("language")
        )
        by_product = tickets_df.group_by("product").agg(pl.len().alias("tickets")).sort("product")
        by_priority = (
            tickets_df.group_by("priority").agg(pl.len().alias("tickets")).sort("priority")
        )
        panels = [by_channel, by_language, by_product, by_priority]
        if joined_df is not None:
            by_category = (
                joined_df.group_by("category").agg(pl.len().alias("tickets")).sort("category")
            )
            panels.append(by_category)
        table_view = mo.vstack([mo.md("## EVA ticket dataset distributions"), mo.hstack(panels)])
    table_view
    return


@app.cell
def _(mo, pl, plt, tickets_df):
    if tickets_df is not None and {"product", "priority"}.issubset(tickets_df.columns):
        grouped = (
            tickets_df.group_by(["product", "priority"])
            .agg(pl.len().alias("count"))
            .sort(["product", "priority"])
        )
        products = sorted(tickets_df["product"].drop_nulls().unique().to_list())
        priorities = ["low", "normal", "high"]
        counts_map = {
            (row["product"], row["priority"]): row["count"] for row in grouped.iter_rows(named=True)
        }
        fig, ax = plt.subplots(figsize=(8, 4))
        width = 0.25
        x_positions = list(range(len(products)))
        for idx, prio in enumerate(priorities):
            offsets = [x + (idx - 1) * width for x in x_positions]
            heights = [counts_map.get((prod, prio), 0) for prod in products]
            ax.bar(offsets, heights, width=width, label=prio)
        ax.set_xticks(x_positions)
        ax.set_xticklabels(products)
        ax.set_ylabel("Ticket count")
        ax.set_title("Tickets by product and priority (n=3,000)")
        ax.legend(title="Priority")
        fig.tight_layout()
        chart_view = fig
    else:
        chart_view = mo.md("Chart renders once `data/samples/tickets.csv` is present.")
    chart_view
    return


if __name__ == "__main__":
    app.run()
