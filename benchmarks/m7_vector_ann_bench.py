"""Reproducible M7 benchmarks: ANN against exact top-k search, and hybrid SQL search.

Suite 1 (``recall``) compares latency and Recall@k of IVF-Flat with the exact baseline.
Suite 2 (``hybrid``) combines SQL conditions of different selectivity with ranking.
Suite 3 (``cost``) measures embedding time, index build time, size, and memory.
Suite 4 (``dimension``) compares both indexes with shorter and longer vectors.

Embedding time is measured only in suite 3 and is never part of a search time. Recall uses
more queries than the timed runs. Most tickets share their text with others, so stored
vectors form tight groups, which is favorable to a clustered index.
"""

from __future__ import annotations

import argparse
import csv
import random
import sys
import tempfile
import time
import tracemalloc
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, replace
from pathlib import Path

from dbcore.indexing import BPlusTreeIndex
from dbcore.query import QueryExecutor
from dbcore.query.hybrid import HybridHit, HybridSearchExecutor
from dbcore.storage import BufferPool, DiskManager, RowLayout, TableStore
from dbcore.storage.buffer.policies import LRUPolicy
from dbcore.vector import (
    ExactVectorIndex,
    IVFFlatIndex,
    SearchHit,
    VectorStore,
    cosine_similarity,
    recall_at_k,
)
from ticketdesk.knowledge import load_kb_jsonl
from ticketdesk.knowledge.embeddings import MODEL_NAME, embed_texts
from ticketdesk.schema import TICKETS_SCHEMA

try:
    from benchmarks.harness import (  # ty: ignore[import-not-found]
        BenchmarkResult,
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )
except ModuleNotFoundError:
    from harness import (  # ty: ignore[import-not-found]
        BenchmarkResult,
        CorrectnessCheck,
        run_benchmark,
        save_result,
    )

ROOT = Path(__file__).resolve().parents[1]
TICKETS_SOURCE = "data/samples/tickets.csv"
KB_SOURCE = "data/samples/kb_articles.jsonl"
DIMENSION = 64
DIMENSIONS = (32, 64, 128)
DIMENSION_COUNT = 1000
NLIST = 16
TICKET_COUNTS = (1000, 3000)
TOP_K = (5, 10, 20)
NPROBES = (1, 2, 4, 8, 16)
TIMED_QUERIES = 6
RECALL_QUERIES = 30
HYBRID_K = 10
HYBRID_NPROBE = 4

type Vector = tuple[float, ...]

# Each SQL condition is paired with the same condition in Python for checking.
FILTERS: tuple[tuple[str, str, Callable[[Mapping[str, str]], bool]], ...] = (
    ("all", "", lambda row: True),
    ("third", " WHERE priority = 'high'", lambda row: row["priority"] == "high"),
    (
        "tenth",
        " WHERE priority = 'high' AND channel = 'email'",
        lambda row: row["priority"] == "high" and row["channel"] == "email",
    ),
    (
        "hundredth",
        " WHERE priority = 'high' AND channel = 'email' AND product = 'serum'",
        lambda row: (
            row["priority"] == "high" and row["channel"] == "email" and row["product"] == "serum"
        ),
    ),
)


@dataclass(frozen=True)
class Settings:
    """Run parameters shared by every scenario."""

    seed: int
    warmup: int
    runs: int
    command: tuple[str, ...]


@dataclass(frozen=True)
class Dataset:
    """Source texts, their vectors, and query vectors embedded in the same batch."""

    name: str
    source: str
    texts: list[tuple[str, str, dict[str, str]]]
    vectors: dict[str, Vector]
    queries: list[Vector]
    asked: list[str]
    dimension: int

    @property
    def size(self) -> int:
        return len(self.vectors)


@dataclass(frozen=True)
class Indexes:
    """The exact baseline and the ANN index over one vector store."""

    path: Path
    exact: ExactVectorIndex
    ann: IVFFlatIndex
    store_build_ms: float


def _measure[T](
    settings: Settings,
    name: str,
    action: Callable[[], T],
    verify: Callable[[T], list[CorrectnessCheck]],
    *,
    data: Dataset,
    operations: int,
    config: Mapping[str, object],
) -> tuple[BenchmarkResult, T]:
    """Time ``action`` alone, require equal output from every run, then verify it."""
    outputs: list[T] = []

    def run_once() -> list[CorrectnessCheck]:
        outputs.append(action())
        return []

    result = run_benchmark(
        name=name,
        fn=run_once,
        operations_per_run=operations,
        dataset_source=data.source,
        dataset_size=data.size,
        config={
            "embedding_model": MODEL_NAME,
            "dimension": data.dimension,
            "vectors": data.size,
            **config,
            "operations_per_run": operations,
        },
        seed=settings.seed,
        command=settings.command,
        warmup_runs=settings.warmup,
        measured_runs=settings.runs,
    )
    stable = all(output == outputs[0] for output in outputs)
    checks = [
        *verify(outputs[0]),
        CorrectnessCheck("runs_identical", stable, f"{len(outputs)} run(s) gave the same output"),
    ]
    return replace(result, correctness=checks), outputs[0]


def _embed(
    name: str,
    source: str,
    records: Sequence[tuple[str, str]],
    asked: list[str],
    dimension: int,
) -> Dataset:
    """Embed the records and queries together, because word weights depend on the batch."""
    texts = [(key, text, {}) for key, text in records]
    queries = [(f"query-{i}", text, {}) for i, text in enumerate(asked)]
    vectors = [item.vector for item in embed_texts([*texts, *queries], dimension=dimension).items]
    return Dataset(
        name=name,
        source=source,
        texts=texts,
        vectors=dict(zip((key for key, _ in records), vectors, strict=False)),
        queries=vectors[len(records) :],
        asked=asked,
        dimension=dimension,
    )


def _load_datasets(seed: int) -> tuple[list[Dataset], list[dict[str, str]]]:
    with (ROOT / TICKETS_SOURCE).open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    tickets = [
        (row["ticket_id"], f"{row['subject']} {row['message']} {row['product']}") for row in rows
    ]
    articles = [
        (item.doc_id, f"{item.title} {' '.join(item.tags)} {item.body_markdown}")
        for item in load_kb_jsonl(ROOT / KB_SOURCE)
    ]
    rng = random.Random(seed)
    from_tickets = [text for _, text in rng.sample(tickets, RECALL_QUERIES)]
    from_articles = [text for _, text in rng.sample(articles, RECALL_QUERIES // 2)]
    # Tickets are searched with ticket texts and, as unseen texts, with article texts.
    mixed = [text for pair in zip(from_articles, from_tickets, strict=False) for text in pair]

    datasets = [
        _embed("articles", KB_SOURCE, articles, from_tickets, DIMENSION),
        *(
            _embed("tickets", TICKETS_SOURCE, tickets[:count], mixed, DIMENSION)
            for count in TICKET_COUNTS
        ),
    ]
    return datasets, rows


def _build_indexes(path: Path, data: Dataset, seed: int) -> Indexes:
    start = time.perf_counter()
    store = VectorStore(path / "vectors", data.dimension)
    for key, vector in data.vectors.items():
        store.upsert(key, vector)
    elapsed = (time.perf_counter() - start) * 1000
    ann = IVFFlatIndex(store, path / "ivf", nlist=NLIST, seed=seed)
    ann.build()
    return Indexes(path, ExactVectorIndex(store), ann, elapsed)


def _pairs(hits: Sequence[SearchHit | HybridHit]) -> list[tuple[str, float]]:
    return [(hit.item_id, hit.score) for hit in hits]


def _ranked(indexes: Indexes, query: Vector, keys: Sequence[str]) -> list[tuple[str, float]]:
    """Score the given vectors and sort them all, as an independent reference."""
    store = indexes.exact.store
    records = [record for record in map(store.get, keys) if record is not None]
    scored = [(record.item_id, cosine_similarity(query, record.vector)) for record in records]
    return sorted(scored, key=lambda item: (-item[1], item[0]))


# Suite 1: recall and latency


def run_recall_suite(
    settings: Settings, data: Dataset, indexes: Indexes, rows: Sequence[Mapping[str, str]]
) -> list[BenchmarkResult]:
    """Compare every nprobe with exact search for each k."""
    del rows
    timed = data.queries[:TIMED_QUERIES]
    # The first k entries of a top-20 list are the top-k list, for exact and ANN search.
    deepest = max(TOP_K)
    truth = [_ranked(indexes, query, list(data.vectors)) for query in data.queries]
    exact_hits = [indexes.exact.search(query, k=deepest) for query in data.queries]
    results = []
    for nprobe in (None, *NPROBES):
        if nprobe is None:
            found = exact_hits
        else:
            found = [indexes.ann.search(query, k=deepest, nprobe=nprobe) for query in data.queries]
        for k in TOP_K:

            def search(k: int = k, nprobe: int | None = nprobe) -> list[list[tuple[str, float]]]:
                if nprobe is None:
                    return [_pairs(indexes.exact.search(query, k=k)) for query in timed]
                return [_pairs(indexes.ann.search(query, k=k, nprobe=nprobe)) for query in timed]

            recalls = [
                recall_at_k(hits[:k], exact[:k])
                for hits, exact in zip(found, exact_hits, strict=True)
            ]

            def verify(
                output: list[list[tuple[str, float]]],
                k: int = k,
                nprobe: int | None = nprobe,
                found: list[list[SearchHit]] = found,
            ) -> list[CorrectnessCheck]:
                scores = [dict(reference) for reference in truth]
                checks = [
                    CorrectnessCheck(
                        "scores_are_exact",
                        all(
                            scores[index].get(key) == score
                            for index, hits in enumerate(output)
                            for key, score in hits
                        ),
                        "every returned score equals the score of the stored vector",
                    ),
                    CorrectnessCheck(
                        "timed_hits_match_recall_hits",
                        output == [_pairs(hits[:k]) for hits in found[: len(output)]],
                        "timed searches and recall use the same results",
                    ),
                ]
                if nprobe is None or nprobe >= NLIST:
                    checks.append(
                        CorrectnessCheck(
                            "matches_full_sort",
                            all(
                                _pairs(hits[:k]) == reference[:k]
                                for hits, reference in zip(found, truth, strict=True)
                            ),
                            f"{len(found)} queries equal a full sort",
                        )
                    )
                return checks

            mode = "exact" if nprobe is None else f"ivf_p{nprobe}"
            result, _ = _measure(
                settings,
                f"m7_recall_{mode}_k{k}_n{data.size}",
                search,
                verify,
                data=data,
                operations=len(timed),
                config={
                    "suite": "1_recall",
                    "dataset": data.name,
                    "index": "exact" if nprobe is None else "ivf_flat",
                    "nlist": None if nprobe is None else NLIST,
                    "nprobe": nprobe,
                    "k": k,
                    "recall_queries": len(recalls),
                    "recall_at_k": round(sum(recalls) / len(recalls), 4),
                    "lowest_query_recall": round(min(recalls), 4),
                },
            )
            results.append(result)
    return results


# Suite 2: hybrid search


def run_hybrid_suite(
    settings: Settings, data: Dataset, indexes: Indexes, rows: Sequence[Mapping[str, str]]
) -> list[BenchmarkResult]:
    """Combine SQL conditions with exact and ANN ranking, on the largest dataset only."""
    if data.size != max(TICKET_COUNTS):
        return []
    results = []
    with ExitStack() as stack:

        def pool(name: str) -> BufferPool:
            disk = stack.enter_context(DiskManager(indexes.path / name))
            return BufferPool(disk, LRUPolicy(256), 256)

        table = TableStore(TICKETS_SCHEMA, pool("tickets.db"), RowLayout())
        table.insert_records([dict(row) for row in rows])
        table.flush()
        executor = QueryExecutor()
        hybrid = HybridSearchExecutor(executor, {"tickets": table}, indexes.exact, indexes.ann)
        executor.build_index("tickets", "ticket_id", BPlusTreeIndex(pool("tickets.idx")))

        queries = data.queries[:TIMED_QUERIES]
        for label, where, allowed in FILTERS:
            keys = [row["ticket_id"] for row in rows if allowed(row)]
            everything = [_ranked(indexes, query, keys)[:HYBRID_K] for query in data.queries]
            truth = everything[: len(queries)]
            statement = f"SELECT subject, priority, channel, product FROM tickets{where}"
            for mode in ("exact", "ann"):
                for strategy in ("pre", "post"):

                    def search(
                        statement: str = statement, mode: str = mode, strategy: str = strategy
                    ) -> list[list[HybridHit]]:
                        return [
                            hybrid.search(
                                statement,
                                query,
                                k=HYBRID_K,
                                index_mode=mode,
                                strategy=strategy,
                                nprobe=HYBRID_NPROBE,
                            )
                            for query in queries
                        ]

                    def verify(
                        output: list[list[HybridHit]],
                        keys: list[str] = keys,
                        truth: list[list[tuple[str, float]]] = truth,
                        mode: str = mode,
                    ) -> list[CorrectnessCheck]:
                        permitted = set(keys)
                        checks = [
                            CorrectnessCheck(
                                "rows_satisfy_sql",
                                all(hit.item_id in permitted for hits in output for hit in hits),
                                "every row satisfies the condition in the source file",
                            ),
                            CorrectnessCheck(
                                "k_rows_returned",
                                all(len(hits) == min(HYBRID_K, len(keys)) for hits in output),
                                f"{HYBRID_K} rows per query, {len(keys)} rows match",
                            ),
                        ]
                        if mode == "exact":
                            checks.append(
                                CorrectnessCheck(
                                    "matches_full_sort",
                                    [_pairs(hits) for hits in output] == truth,
                                    "same ids, order, and scores as filtering and sorting",
                                )
                            )
                        return checks

                    result, _ = _measure(
                        settings,
                        f"m7_hybrid_{mode}_{strategy}_{label}",
                        search,
                        verify,
                        data=data,
                        operations=len(queries),
                        config={
                            "suite": "2_hybrid",
                            "index": mode,
                            "strategy": strategy,
                            "condition": where.strip() or "none",
                            "rows_matching": len(keys),
                            "selectivity": round(len(keys) / len(rows), 4),
                            "k": HYBRID_K,
                            "starting_nprobe": HYBRID_NPROBE if mode == "ann" else None,
                        },
                    )
                    recalls = []
                    for query, reference in zip(data.queries, everything, strict=True):
                        hits = hybrid.search(
                            statement,
                            query,
                            k=HYBRID_K,
                            index_mode=mode,
                            strategy=strategy,
                            nprobe=HYBRID_NPROBE,
                        )
                        found = {hit.item_id for hit in hits}
                        recalls.append(len(found & {key for key, _ in reference}) / len(reference))
                    result.config["recall_queries"] = len(recalls)
                    result.config["recall_at_k"] = round(sum(recalls) / len(recalls), 4)
                    results.append(result)
    return results


# Suite 3: embedding, build, size, and memory


def _directory_bytes(path: Path) -> int:
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def _peak_kib(action: Callable[[], object]) -> float:
    """Return peak Python memory; run separately because tracing slows the code."""
    tracemalloc.start()
    try:
        action()
        return round(tracemalloc.get_traced_memory()[1] / 1024, 1)
    finally:
        tracemalloc.stop()


def run_cost_suite(
    settings: Settings, data: Dataset, indexes: Indexes, rows: Sequence[Mapping[str, str]]
) -> list[BenchmarkResult]:
    """Measure what the embeddings and the ANN index cost."""
    del rows
    embedding, _ = _measure(
        settings,
        f"m7_embedding_n{data.size}",
        lambda: [item.vector for item in embed_texts(data.texts, dimension=DIMENSION).items],
        lambda output: [
            CorrectnessCheck(
                "one_vector_per_record",
                len(output) == data.size and all(len(vector) == DIMENSION for vector in output),
                f"{len(output)} vectors",
            )
        ],
        data=data,
        operations=data.size,
        config={"suite": "3_cost", "dataset": data.name, "measures": "embedding"},
    )

    def build() -> list[str]:
        indexes.ann.build()
        return [key for posting in indexes.ann._postings for key in posting]

    built, _ = _measure(
        settings,
        f"m7_build_ivf_n{data.size}",
        build,
        lambda output: [
            CorrectnessCheck(
                "every_vector_in_one_cluster",
                sorted(output) == sorted(data.vectors),
                f"{len(output)} vectors in {indexes.ann.cluster_count} clusters",
            )
        ],
        data=data,
        operations=1,
        config={"suite": "3_cost", "dataset": data.name, "measures": "ivf_build", "nlist": NLIST},
    )
    query = data.queries[0]
    built.config.update(
        store_build_ms_once=round(indexes.store_build_ms, 1),
        store_bytes=_directory_bytes(indexes.path / "vectors"),
        ivf_bytes=_directory_bytes(indexes.path / "ivf"),
        cluster_sizes=sorted(len(posting) for posting in indexes.ann._postings),
        build_peak_kib=_peak_kib(indexes.ann.build),
        exact_search_peak_kib=_peak_kib(lambda: indexes.exact.search(query, k=10)),
        ivf_search_peak_kib=_peak_kib(lambda: indexes.ann.search(query, k=10, nprobe=4)),
    )
    return [embedding, built]


# Suite 4: vector dimension


def run_dimension_suite(
    settings: Settings, data: Dataset, indexes: Indexes, rows: Sequence[Mapping[str, str]]
) -> list[BenchmarkResult]:
    """Search the same tickets with 32, 64, and 128 dimensions."""
    del rows
    if data.size != DIMENSION_COUNT:
        return []
    k, nprobe = 10, 4
    records = [(key, text) for key, text, _ in data.texts]
    results = []
    for dimension in DIMENSIONS:
        sized = _embed(data.name, data.source, records, data.asked, dimension)
        built = _build_indexes(indexes.path / f"d{dimension}", sized, settings.seed)
        timed = sized.queries[:TIMED_QUERIES]
        truth = [_ranked(built, query, list(sized.vectors))[:k] for query in sized.queries]
        for index in ("exact", "ivf_flat"):

            def find(
                queries: Sequence[Vector], index: str = index, built: Indexes = built
            ) -> list[list[tuple[str, float]]]:
                if index == "exact":
                    return [_pairs(built.exact.search(query, k=k)) for query in queries]
                return [_pairs(built.ann.search(query, k=k, nprobe=nprobe)) for query in queries]

            found = find(sized.queries)
            recalls = [
                len({key for key, _ in hits} & {key for key, _ in reference}) / k
                for hits, reference in zip(found, truth, strict=True)
            ]

            def verify(
                output: list[list[tuple[str, float]]],
                index: str = index,
                found: list[list[tuple[str, float]]] = found,
                truth: list[list[tuple[str, float]]] = truth,
            ) -> list[CorrectnessCheck]:
                checks = [
                    CorrectnessCheck(
                        "timed_hits_match_recall_hits",
                        output == found[: len(output)],
                        "timed searches and recall use the same results",
                    )
                ]
                if index == "exact":
                    checks.append(
                        CorrectnessCheck(
                            "matches_full_sort", found == truth, f"{len(found)} queries"
                        )
                    )
                return checks

            result, _ = _measure(
                settings,
                f"m7_dimension_{index}_d{dimension}",
                lambda find=find, timed=timed: find(timed),
                verify,
                data=sized,
                operations=len(timed),
                config={
                    "suite": "4_dimension",
                    "dataset": data.name,
                    "index": index,
                    "nlist": None if index == "exact" else NLIST,
                    "nprobe": None if index == "exact" else nprobe,
                    "k": k,
                    "recall_queries": len(recalls),
                    "recall_at_k": round(sum(recalls) / len(recalls), 4),
                },
            )
            results.append(result)
    return results


SUITES = {
    "recall": run_recall_suite,
    "hybrid": run_hybrid_suite,
    "cost": run_cost_suite,
    "dimension": run_dimension_suite,
}


def main(argv: Sequence[str] | None = None) -> int:
    """Run the suites, save one JSON file per scenario, and print a summary."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--seed", type=int, default=302)
    parser.add_argument("--warmup", type=int, default=1, help="Warm-up runs")
    parser.add_argument("--runs", type=int, default=5, help="Measured runs")
    parser.add_argument("--suite", choices=["all", *SUITES], default="all")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "benchmarks" / "results")
    args = parser.parse_args(argv)
    if args.warmup < 0 or args.runs < 1:
        parser.error("--warmup must be >= 0 and --runs >= 1")

    command = ("uv", "run", "python", "benchmarks/m7_vector_ann_bench.py")
    settings = Settings(
        args.seed, args.warmup, args.runs, (*command, *(sys.argv[1:] if argv is None else argv))
    )
    datasets, rows = _load_datasets(args.seed)
    passed = True
    print(f"{'scenario':<34}{'ms/op':>10}{'stdev':>9}{'recall':>9}  ok")
    for data in datasets:
        with tempfile.TemporaryDirectory() as directory:
            indexes = _build_indexes(Path(directory), data, args.seed)
            for name, suite in SUITES.items():
                if args.suite not in ("all", name):
                    continue
                for result in suite(settings, data, indexes, rows):
                    save_result(result, args.output_dir / f"{result.name}.json")
                    operations = int(str(result.config["operations_per_run"]))
                    correct = all(check.passed for check in result.correctness)
                    passed = passed and correct
                    print(
                        f"{result.name:<34}{result.mean_ms / operations:>10.3f}"
                        f"{result.stdev_ms / operations:>9.3f}"
                        f"{result.config.get('recall_at_k', '-'):>9}"
                        f"  {'yes' if correct else 'NO'}",
                        flush=True,
                    )
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
