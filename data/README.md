# Dataset and sample files

This directory holds static sample inputs, synthetic knowledge-base documents, and ignored generator outputs. All records are synthetic.

## Subdirectories

- `samples/`: Small committed CSV files generated with `seed=302` (`customers_sample.csv` with 10 rows and `tickets_sample.csv` with 25 rows).
- `knowledge_base/`: Synthetic markdown troubleshooting articles used to test object storage in M2 and vector search in M5.
- `generated/`: Output directory for larger synthetic batches. Contents are ignored by Git except `.gitkeep`.

## Regenerating data

Run the generator script from the repository root:

```bash
uv run python scripts/generate_data.py --seed 302 --tickets 5000 --output-dir data/generated
```

CSV files exist only for generating or importing synthetic test workloads. `dbcore` persists records in custom binary page files under `.dbdata/`.
