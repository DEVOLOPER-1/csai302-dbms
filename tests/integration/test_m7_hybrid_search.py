"""Hybrid SQL and vector search checked against answers computed from the raw EVA files."""

from __future__ import annotations

import csv
import math
import struct
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest

from dbcore.catalog import ColumnDef, TableSchema
from dbcore.errors import CatalogError, QuerySyntaxError
from dbcore.indexing import BPlusTreeIndex
from dbcore.query import QueryExecutor
from dbcore.query.hybrid import HybridHit, HybridSearchExecutor
from dbcore.storage import BufferPool, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.types import ColumnType, Record
from dbcore.vector import DistanceMetric, ExactVectorIndex, IVFFlatIndex, VectorStore
from ticketdesk.knowledge import load_kb_jsonl
from ticketdesk.knowledge.embeddings import embed_texts
from ticketdesk.schema import TICKET_LABELS_SCHEMA, TICKETS_SCHEMA

SAMPLES = Path(__file__).resolve().parents[2] / "data" / "samples"
DIMENSION = 32
NLIST = 8
NUM_LABELED = 300
NUM_UNLABELED = 60

type Vectors = dict[str, tuple[float, ...]]

ARTICLES_SCHEMA = TableSchema(
    name="articles",
    primary_key="article_id",
    columns=(
        ColumnDef("article_id", ColumnType.TEXT),
        ColumnDef("title", ColumnType.TEXT),
        ColumnDef("category", ColumnType.TEXT),
    ),
)

JOIN = "FROM tickets JOIN ticket_labels ON tickets.ticket_id = ticket_labels.ticket_id"

# Each statement is paired with the same condition written in Python.
FILTERS: list[tuple[str, Callable[[Record], bool]]] = [
    ("SELECT subject FROM tickets", lambda r: True),
    ("SELECT subject FROM tickets WHERE priority = 'high'", lambda r: r["priority"] == "high"),
    (
        "SELECT subject FROM tickets WHERE priority = 'high' AND channel = 'email'",
        lambda r: r["priority"] == "high" and r["channel"] == "email",
    ),
    (
        "SELECT subject FROM tickets WHERE product = 'serum' AND language != 'ar' "
        "OR ticket_id < 'T000200'",
        lambda r: (
            (r["product"] == "serum" and r["language"] != "ar") or str(r["ticket_id"]) < "T000200"
        ),
    ),
    (
        "SELECT subject FROM tickets WHERE ticket_id BETWEEN 'T000500' AND 'T001500'",
        lambda r: "T000500" <= str(r["ticket_id"]) <= "T001500",
    ),
    (
        f"SELECT subject {JOIN} WHERE category = 'billing' AND priority = 'high'",
        lambda r: r.get("category") == "billing" and r["priority"] == "high",
    ),
    (
        f"SELECT subject {JOIN} WHERE is_escalated = TRUE AND resolution_time_hours > 12.5",
        lambda r: r.get("is_escalated") is True and float(str(r["resolution_time_hours"])) > 12.5,
    ),
    (f"SELECT subject {JOIN}", lambda r: "category" in r),
    ("SELECT subject FROM tickets WHERE priority = 'unknown'", lambda r: False),
]


@dataclass
class Eva:
    """An opened hybrid database plus the source rows and vectors it was built from."""

    root: Path
    rows: dict[str, Record]
    vectors: Vectors
    query: tuple[float, ...]
    executor: QueryExecutor
    tables: dict[str, TableStore]
    store: VectorStore
    ann: IVFFlatIndex
    hybrid: HybridSearchExecutor
    disks: list[DiskManager]

    def close(self) -> None:
        for disk in self.disks:
            disk.close()


def _csv(name: str) -> list[dict[str, str]]:
    with (SAMPLES / name).open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _open(root: Path, rows: dict[str, Record], vectors: Vectors, query: Sequence[float]) -> Eva:
    disk = DiskManager(root / "pages.db")
    pool = BufferPool(disk, LRUPolicy(64), 64)
    tables = {
        schema.name: TableStore(schema, pool, RowLayout())
        for schema in (TICKETS_SCHEMA, TICKET_LABELS_SCHEMA)
    }
    executor = QueryExecutor()
    store = VectorStore(root / "vectors", DIMENSION)
    ann = IVFFlatIndex(store, nlist=NLIST)
    hybrid = HybridSearchExecutor(executor, tables, ExactVectorIndex(store), ann)
    return Eva(
        root, rows, vectors, tuple(query), executor, tables, store, ann, hybrid, disks=[disk]
    )


def _add_index(eva: Eva, table: str, column: str) -> None:
    disk = DiskManager(eva.root / f"{table}_{column}_{len(eva.disks)}.idx")
    eva.disks.append(disk)
    eva.executor.build_index(table, column, BPlusTreeIndex(BufferPool(disk, LRUPolicy(64), 64)))


def _build(root: Path) -> Eva:
    labels = {row["ticket_id"]: row for row in _csv("tickets_labeled.csv")[:NUM_LABELED]}
    tickets = _csv("tickets.csv")
    unlabeled = [row for row in tickets if row["ticket_id"] not in labels][:NUM_UNLABELED]
    chosen: list[Record] = [
        dict(row) for row in [*(r for r in tickets if r["ticket_id"] in labels), *unlabeled]
    ]
    typed: list[Record] = [
        {
            **row,
            "resolution_time_hours": float(row["resolution_time_hours"]),
            "is_escalated": row["is_escalated"] == "1",
        }
        for row in labels.values()
    ]
    # The query is embedded together with the tickets, so both use the same word weights.
    texts = [
        (str(row["ticket_id"]), f"{row['subject']} {row['message']} {row['product']}", {})
        for row in chosen
    ]
    texts.append(("query", "Refund for a broken perfume, order arrived late", {}))
    embedded = {item.record_id: item.vector for item in embed_texts(texts, dimension=32).items}
    query = embedded.pop("query")

    rows = {str(row["ticket_id"]): row for row in chosen}
    for row in typed:
        rows[str(row["ticket_id"])] = rows[str(row["ticket_id"])] | row
    eva = _open(root, rows, embedded, query)
    eva.tables["tickets"].insert_records(chosen)
    eva.tables["ticket_labels"].insert_records(typed)
    for table in eva.tables.values():
        table.flush()
    for item_id, vector in embedded.items():
        eva.store.upsert(item_id, vector)
    eva.ann.build()
    return eva


@pytest.fixture(scope="module")
def eva(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Eva]:
    built = _build(tmp_path_factory.mktemp("eva"))
    for table in built.tables:
        _add_index(built, table, "ticket_id")
    yield built
    built.close()


def _score(query: Sequence[float], source: Sequence[float], metric: DistanceMetric) -> float:
    vector = struct.unpack(f"<{len(source)}f", struct.pack(f"<{len(source)}f", *source))
    if metric == DistanceMetric.EUCLIDEAN:
        return math.dist(query, vector)
    dot = math.fsum(a * b for a, b in zip(query, vector, strict=True))
    return dot / (math.hypot(*query) * math.hypot(*vector))


def _expected(
    eva: Eva, allowed: Callable[[Record], bool], k: int, metric: DistanceMetric
) -> list[str]:
    """Filter the raw rows in Python, score them all, and sort: best first, then by id."""
    sign = -1 if metric == DistanceMetric.COSINE else 1
    ranked = sorted(
        (sign * round(_score(eva.query, eva.vectors[key], metric), 12), key)
        for key, row in eva.rows.items()
        if allowed(row)
    )
    return [key for _, key in ranked[:k]]


def _ids(hits: Sequence[HybridHit]) -> list[str]:
    return [hit.item_id for hit in hits]


@pytest.mark.parametrize("metric", list(DistanceMetric))
@pytest.mark.parametrize("strategy", ["pre", "post"])
@pytest.mark.parametrize(("statement", "allowed"), FILTERS)
def test_every_mode_matches_the_raw_data(
    eva: Eva,
    statement: str,
    allowed: Callable[[Record], bool],
    strategy: str,
    metric: DistanceMetric,
) -> None:
    for k in (1, 5, 40):
        expected = _expected(eva, allowed, k, metric)
        hits = eva.hybrid.search(statement, eva.query, k=k, strategy=strategy, metric=metric)
        assert _ids(hits) == expected
        for hit in hits:
            assert hit.score == pytest.approx(_score(eva.query, eva.vectors[hit.item_id], metric))
            assert hit.row == {"subject": eva.rows[hit.item_id]["subject"]}

        def ann(nprobe: int, k: int = k) -> list[HybridHit]:
            return eva.hybrid.search(
                statement,
                eva.query,
                k=k,
                index_mode="ann",
                strategy=strategy,
                metric=metric,
                nprobe=nprobe,
            )

        # Reading every cluster is exact.
        assert _ids(ann(NLIST)) == expected
        # Reading one cluster can miss nearer rows, but never returns a wrong or missing row.
        approximate = ann(1)
        assert len(approximate) == len(expected)
        assert all(allowed(eva.rows[hit.item_id]) for hit in approximate)
        sign = -1 if metric == DistanceMetric.COSINE else 1
        order = [(sign * hit.score, hit.item_id) for hit in approximate]
        assert order == sorted(order)


def test_ann_reads_more_clusters_until_enough_rows_match(eva: Eva) -> None:
    rare = f"SELECT subject {JOIN} WHERE category = 'billing' AND priority = 'high'"
    for strategy in ("pre", "post"):
        _, easy = eva.hybrid.search_with_stats(
            "SELECT subject FROM tickets", eva.query, index_mode="ann", strategy=strategy, nprobe=1
        )
        hits, hard = eva.hybrid.search_with_stats(
            rare, eva.query, k=1000, index_mode="ann", strategy=strategy, nprobe=1
        )
        assert easy.nprobe == 1
        assert hard.nprobe == NLIST
        assert len(hits) == sum(
            row.get("category") == "billing" and row["priority"] == "high"
            for row in eva.rows.values()
        )


def test_indexes_change_the_work_but_not_the_answer(tmp_path: Path) -> None:
    eva = _build(tmp_path)
    try:
        statement = "SELECT * FROM tickets WHERE priority = 'high' AND channel = 'email'"
        plain = {s: eva.hybrid.search(statement, eva.query, strategy=s) for s in ("pre", "post")}
        for table, column in (
            ("tickets", "ticket_id"),
            ("ticket_labels", "ticket_id"),
            ("tickets", "priority"),
        ):
            _add_index(eva, table, column)
        for strategy, before in plain.items():
            assert eva.hybrid.search(statement, eva.query, strategy=strategy) == before
        assert plain["pre"] == plain["post"]
        assert set(plain["pre"][0].row) == set(TICKETS_SCHEMA.column_names())

        # Everything is durable: reopen the tables, vectors, and ANN index from disk.
        eva.close()
        eva = _open(tmp_path, eva.rows, eva.vectors, eva.query)
        for mode in ("exact", "ann"):
            hits = eva.hybrid.search(statement, eva.query, index_mode=mode, nprobe=NLIST)
            assert hits == plain["pre"]

        # A deleted vector disappears from every mode, although its row still exists.
        gone = plain["pre"][0].item_id
        assert eva.ann.delete(gone)
        for mode in ("exact", "ann"):
            for strategy in ("pre", "post"):
                hits = eva.hybrid.search(
                    statement, eva.query, index_mode=mode, strategy=strategy, nprobe=NLIST
                )
                assert _ids(hits)[:4] == _ids(plain["pre"])[1:]
    finally:
        eva.close()


def test_refund_articles_nearest_to_a_ticket(tmp_path: Path) -> None:
    ticket = next(row for row in _csv("tickets.csv") if row["ticket_id"] == "T002701")
    articles = load_kb_jsonl(SAMPLES / "kb_articles.jsonl")
    texts = [(item.doc_id, f"{item.title} {item.body_markdown}", {}) for item in articles]
    texts.append(("query", f"{ticket['subject']} {ticket['message']}", {}))
    batch = embed_texts(texts, dimension=DIMENSION)
    vectors = {item.record_id: item.vector for item in batch.items}
    query = vectors.pop("query")
    refunds = {item.doc_id for item in articles if item.category == "refund"}
    ranked = sorted(
        (-round(_score(query, vectors[key], DistanceMetric.COSINE), 12), key) for key in refunds
    )
    assert len(ranked) > 5

    with DiskManager(tmp_path / "articles.db") as disk:
        table = TableStore(ARTICLES_SCHEMA, BufferPool(disk, LRUPolicy(16), 16), RowLayout())
        table.insert_records(
            [
                {"article_id": item.doc_id, "title": item.title, "category": item.category}
                for item in articles
            ]
        )
        store = VectorStore(tmp_path / "vectors", DIMENSION)
        for key, vector in vectors.items():
            store.upsert(key, vector)
        ann = IVFFlatIndex(store, nlist=NLIST)
        ann.build()
        statement = "SELECT title AS name, category FROM articles WHERE category = 'refund'"
        hybrid = HybridSearchExecutor(
            QueryExecutor(), {"articles": table}, ExactVectorIndex(store), ann
        )
        for mode in ("exact", "ann"):
            for strategy in ("pre", "post"):
                hits = hybrid.search(
                    statement, query, index_mode=mode, strategy=strategy, nprobe=NLIST
                )
                assert _ids(hits) == [key for _, key in ranked[:5]]
                assert all(hit.row["category"] == "refund" for hit in hits)
                assert set(hits[0].row) == {"name", "category"}

        without_ann = HybridSearchExecutor(
            QueryExecutor(), {"articles": table}, ExactVectorIndex(store)
        )
        with pytest.raises(ValueError, match="needs an ANN index"):
            without_ann.search(statement, query, index_mode="ann")


@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("SELECT subject FROM tickets LIMIT 3", QuerySyntaxError),
        ("SELECT subject FROM tickets ORDER BY subject", QuerySyntaxError),
        ("SELECT COUNT(*) FROM tickets", QuerySyntaxError),
        ("EXPLAIN SELECT subject FROM tickets", QuerySyntaxError),
        ("DELETE FROM tickets", QuerySyntaxError),
        ("SELECT subject FROM missing", CatalogError),
        ("SELECT missing FROM tickets", CatalogError),
        ("SELECT subject FROM tickets WHERE missing = 1", CatalogError),
        ("SELECT subject FROM tickets WHERE priority = 1", CatalogError),
        (
            JOIN.replace("FROM", "SELECT subject FROM").replace("JOIN", "LEFT JOIN"),
            QuerySyntaxError,
        ),
        (
            "SELECT subject FROM tickets JOIN ticket_labels ON tickets.product = "
            "ticket_labels.category",
            QuerySyntaxError,
        ),
    ],
)
def test_unsupported_statements_are_rejected(
    eva: Eva, statement: str, error: type[Exception]
) -> None:
    for strategy in ("pre", "post"):
        with pytest.raises(error):
            eva.hybrid.search(statement, eva.query, strategy=strategy)


def test_invalid_arguments_are_rejected(eva: Eva) -> None:
    statement = "SELECT subject FROM tickets"
    with pytest.raises(ValueError, match="k must be"):
        eva.hybrid.search(statement, eva.query, k=0)
    with pytest.raises(ValueError, match="nprobe must be"):
        eva.hybrid.search(statement, eva.query, nprobe=0)
    with pytest.raises(ValueError, match="magic"):
        eva.hybrid.search(statement, eva.query, index_mode="magic")
    with pytest.raises(ValueError, match="during"):
        eva.hybrid.search(statement, eva.query, strategy="during")
    nothing = "SELECT subject FROM tickets WHERE priority = 'unknown'"
    for mode in ("exact", "ann"):
        for text in (statement, nothing):
            with pytest.raises(ValueError, match="dimension"):
                eva.hybrid.search(text, eva.query[:-1], index_mode=mode)
