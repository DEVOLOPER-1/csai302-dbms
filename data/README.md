# Dataset and sample files

This directory holds user-provided dataset inputs and knowledge-base documents.

## Subdirectories

- `samples/`: Directory for dataset CSV files supplied by the team for testing and benchmarks.
- `knowledge_base/`: Markdown troubleshooting articles used to test object storage in M2 and vector search in M5.

CSV files exist only for importing external workloads into `dbcore`. `dbcore` persists records in custom binary page files under `.dbdata/`.
