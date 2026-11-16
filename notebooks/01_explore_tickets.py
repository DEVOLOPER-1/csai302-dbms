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
    candidates = sorted(Path("data").rglob("*tickets*.csv"))
    tickets_df = pl.read_csv(candidates[0]) if candidates else None
    summary = (
        mo.md(f"Loaded `{candidates[0]}` ({tickets_df.height} rows).")
        if tickets_df is not None
        else mo.md("Place a ticket CSV file in `data/samples/` to explore distributions.")
    )
    summary
    return candidates, summary, tickets_df


@app.cell
def _(mo, pl, tickets_df):
    if tickets_df is None:
        table_view = mo.md("No ticket dataset loaded yet.")
    else:
        cols = [col for col in ("category", "priority") if col in tickets_df.columns]
        counts = tickets_df.group_by(cols).agg(pl.len().alias("tickets"))
        table_view = mo.vstack([mo.md("## Ticket dataset summary"), counts])
    table_view
    return


@app.cell
def _(mo, pl, plt, tickets_df):
    if tickets_df is not None and {"category", "priority"}.issubset(tickets_df.columns):
        grouped = (
            tickets_df.group_by(["category", "priority"])
            .agg(pl.len().alias("count"))
            .sort(["category", "priority"])
        )
        categories = sorted(tickets_df["category"].drop_nulls().unique().to_list())
        priorities = sorted(tickets_df["priority"].drop_nulls().unique().to_list())
        counts_map = {
            (row["category"], row["priority"]): row["count"]
            for row in grouped.iter_rows(named=True)
        }
        fig, ax = plt.subplots(figsize=(7, 4))
        width = 0.8 / max(len(priorities), 1)
        x_positions = list(range(len(categories)))
        for idx, prio in enumerate(priorities):
            offsets = [x + (idx - (len(priorities) - 1) / 2) * width for x in x_positions]
            heights = [counts_map.get((cat, prio), 0) for cat in categories]
            ax.bar(offsets, heights, width=width, label=prio)
        ax.set_xticks(x_positions)
        ax.set_xticklabels(categories)
        ax.set_ylabel("Ticket count")
        ax.set_title("Tickets by category and priority")
        ax.legend(title="Priority")
        fig.tight_layout()
        chart_view = fig
    else:
        chart_view = mo.md("Chart renders once a dataset with `category` and `priority` exists.")
    chart_view
    return


if __name__ == "__main__":
    app.run()
