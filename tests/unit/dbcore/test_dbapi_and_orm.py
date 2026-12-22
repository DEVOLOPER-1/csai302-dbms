"""PEP 249 driver, dbcore:// dialect, ORM models, and Alembic (issue #24)."""

from __future__ import annotations

import csv
import subprocess
import sys
import threading
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import exc
from sqlalchemy.orm import Session

from dbcore import dbapi
from dbcore.catalog import Catalog
from dbcore.indexing import BPlusTreeIndex
from dbcore.storage.buffer import BufferPool, LRUPolicy
from dbcore.storage.disk import DiskManager
from ticketdesk.models import AgentAction, Base, Ticket, TicketLabel, migrate, open_engine
from ticketdesk.schema import ALL_SCHEMAS

INJECTIONS = [
    "' OR '1'='1",
    "T000004'; DROP TABLE tickets; --",
    "?",
    ":id",
    "''",
    "\\'",
    "/* x */",
    "line\nbreak ؟ عربي",
]
TICKETS_CSV = Path(__file__).resolve().parents[3] / "data" / "samples" / "tickets.csv"


def _ticket(ticket_id: str, **changes: str) -> Ticket:
    values = {
        "created_at": "2025-11-11T13:41:00",
        "channel": "email",
        "customer_id": "CU1",
        "language": "en",
        "subject": "s",
        "message": "m",
        "product": "serum",
        "priority": "high",
    }
    return Ticket(ticket_id=ticket_id, **(values | changes))


@pytest.fixture
def items(tmp_dbdata_dir: Path):
    with dbapi.connect(tmp_dbdata_dir) as connection:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE items (id TEXT PRIMARY KEY, n INT, f FLOAT, ok BOOL, b BYTES)")
        cursor.executemany(
            "INSERT INTO items (id, n, f, ok, b) VALUES (?, ?, ?, ?, ?)",
            [
                ("a", 1, 1.5, True, b"\x00'"),
                ("b", -2, 2, False, None),
                ("c", None, None, None, b""),
            ],
        )
        connection.commit()
        yield connection


def test_module_attributes() -> None:
    assert (dbapi.apilevel, dbapi.threadsafety, dbapi.paramstyle) == ("2.0", 1, "qmark")
    assert issubclass(dbapi.ProgrammingError, dbapi.DatabaseError)
    assert issubclass(dbapi.OperationalError, dbapi.DatabaseError)
    assert issubclass(dbapi.DatabaseError, dbapi.Error)
    assert dbapi.Timestamp(2025, 1, 2, 3, 4, 5) == "2025-01-02T03:04:05"


def test_round_trip_fetching_and_description(items: dbapi.Connection) -> None:
    cursor = items.cursor().execute("SELECT * FROM items")
    assert cursor.rowcount == 3
    assert cursor.description is not None
    assert [column[0] for column in cursor.description] == ["id", "n", "f", "ok", "b"]
    assert cursor.description[0][1] == dbapi.STRING
    assert cursor.description[1][1] == dbapi.NUMBER
    assert cursor.description[1][1] != dbapi.STRING
    assert [column[6] for column in cursor.description] == [False, True, True, True, True]
    assert cursor.fetchone() == ("a", 1, 1.5, True, b"\x00'")
    assert cursor.fetchmany(1) == [("b", -2, 2.0, False, None)]
    assert cursor.fetchall() == [("c", None, None, None, b"")]
    assert cursor.fetchone() is None
    assert list(cursor.execute("SELECT id FROM items LIMIT ?", (2,))) == [("a",), ("b",)]


def test_both_parameter_styles(items: dbapi.Connection) -> None:
    cursor = items.cursor()
    assert cursor.execute("SELECT n FROM items WHERE id=?", ["a"]).fetchall() == [(1,)]
    assert cursor.execute("SELECT id FROM items WHERE n = :n", {"n": -2}).fetchall() == [("b",)]
    assert cursor.execute("SELECT id FROM items WHERE ok = ?", [False]).fetchall() == [("b",)]
    rows = cursor.execute(
        "SELECT id FROM items WHERE f BETWEEN :lo AND :hi", {"lo": 1e-9, "hi": 1e20}
    ).fetchall()
    assert rows == [("a",), ("b",)]
    cursor.execute("INSERT INTO items (id, n) VALUES (:id, :n)", {"id": "d", "n": 4})
    assert cursor.rowcount == 1
    assert cursor.execute("SELECT f FROM items WHERE id = 'd'").fetchall() == [(None,)]


@pytest.mark.parametrize("payload", INJECTIONS)
def test_injection_text_is_inert(items: dbapi.Connection, payload: str) -> None:
    cursor = items.cursor()
    for sql, params in (
        ("SELECT id FROM items WHERE id = ?", (payload,)),
        ("SELECT id FROM items WHERE id = :id", {"id": payload}),
    ):
        assert cursor.execute(sql, params).fetchall() == []
    cursor.execute("INSERT INTO items (id) VALUES (?)", (payload,))
    assert cursor.execute("SELECT id FROM items WHERE id = ?", (payload,)).fetchall() == [
        (payload,)
    ]
    assert items.table_names() == ["items"]
    assert cursor.execute("SELECT id FROM items").rowcount == 4


@settings(max_examples=100, deadline=None)
@given(value=st.text() | st.integers() | st.floats(allow_nan=False, allow_infinity=False))
def test_bound_values_reach_the_parser_unchanged(value: str | int | float) -> None:
    from dbcore.dbapi import _sql
    from dbcore.query.parser import parse

    try:
        str(value).encode()
    except UnicodeEncodeError:
        return
    tokens = _sql.bind(_sql.tokenize("SELECT a FROM t WHERE a=? LIMIT 1"), [value])
    parsed = parse(_sql.render(tokens))
    assert parsed.predicate_value == value
    assert type(parsed.predicate_value) is type(value)
    assert parsed.limit == 1


@pytest.mark.parametrize(
    ("sql", "params"),
    [
        ("SELECT * FROM items; DROP TABLE items", None),
        ("SELECT * FROM items;;", None),
        ("INSERT INTO items (id) VALUES ('x'); SELECT * FROM items", None),
        ("SELECT * FROM items -- comment", None),
        ("SELECT * FROM items WHERE id = 'open", None),
        ("", None),
        ("SELECT * FROM missing", None),
        ("SELECT nope FROM items", None),
        ("SELECT * FROM items WHERE id = ?", None),
        ("SELECT * FROM items WHERE id = ?", ("a", "b")),
        ("SELECT * FROM items WHERE id = ?", "a"),
        ("SELECT * FROM items WHERE id = :id", {}),
        ("SELECT * FROM items WHERE id = :id", ("a",)),
        ("SELECT * FROM items WHERE id = ?", {"id": "a"}),
        ("SELECT * FROM items WHERE id = ?", (object(),)),
        ("SELECT * FROM items WHERE id = ?", (None,)),
        ("INSERT INTO items (id, id) VALUES ('x', 'y')", None),
        ("INSERT INTO items (id, n) VALUES ('x')", None),
        ("INSERT INTO items (nope) VALUES ('x')", None),
        ("CREATE TABLE items (id TEXT)", None),
        ("CREATE TABLE t (a TEXT, a INT)", None),
        ("CREATE TABLE t (a TEXT, PRIMARY KEY (z))", None),
    ],
)
def test_invalid_statements(items: dbapi.Connection, sql: str, params: object) -> None:
    with pytest.raises(dbapi.ProgrammingError):
        items.cursor().execute(sql, params)  # ty: ignore[invalid-argument-type]
    assert items.cursor().execute("SELECT * FROM items").rowcount == 3


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE items",
        "DELETE FROM items",
        "UPDATE items SET n = 1",
        "CREATE INDEX i ON items (n)",
        "CREATE TABLE t (a DECIMAL)",
        "CREATE TABLE t (a TEXT UNIQUE)",
        "CREATE TABLE t (a TEXT, FOREIGN KEY (a) REFERENCES items (id))",
        "CREATE TABLE t (a TEXT, b TEXT, PRIMARY KEY (a, b))",
    ],
)
def test_unsupported_statements(items: dbapi.Connection, sql: str) -> None:
    with pytest.raises(dbapi.NotSupportedError):
        items.cursor().execute(sql)


@pytest.mark.parametrize(
    ("rows", "error"),
    [
        ([("x", 1), ("a", 1)], dbapi.IntegrityError),
        ([("x", 1), ("x", 2)], dbapi.IntegrityError),
        ([("x", 1), (None, 2)], dbapi.IntegrityError),
        ([("x", 1), ("y", "text")], dbapi.DataError),
        ([("x", 1), ("y", 1 << 63)], dbapi.DataError),
        ([("x", 1), ("\ud800", 1)], dbapi.DataError),
        ([("x", 1), ("y" * 5000, 1)], dbapi.DatabaseError),
    ],
)
def test_failed_batches_insert_nothing(
    items: dbapi.Connection, rows: list[tuple[str, int]], error: type[Exception]
) -> None:
    with pytest.raises(error):
        items.cursor().executemany("INSERT INTO items (id, n) VALUES (?, ?)", rows)
    assert items.cursor().execute("SELECT * FROM items").rowcount == 3
    # The failure must not leave the write lock held.
    with dbapi.connect(items._database.data_dir, timeout=0) as other:
        other.cursor().execute("INSERT INTO items (id) VALUES ('z')")


def test_rollback_discards_rows_and_tables(items: dbapi.Connection) -> None:
    cursor = items.cursor()
    cursor.execute("INSERT INTO items (id) VALUES ('z')")
    cursor.execute("CREATE TABLE extra (a INT)")
    cursor.execute("INSERT INTO extra VALUES (1)")
    items.rollback()
    assert cursor.execute("SELECT * FROM items").rowcount == 3
    assert items.table_names() == ["items"]
    with pytest.raises(dbapi.ProgrammingError, match="Unknown table"):
        cursor.execute("SELECT * FROM extra")
    cursor.execute("INSERT INTO items (id) VALUES ('z')")
    cursor.execute("CREATE TABLE extra (b TEXT)")
    assert cursor.execute("SELECT b FROM extra").fetchall() == []


def test_connections_are_isolated_until_commit(items: dbapi.Connection) -> None:
    directory = items._database.data_dir
    with dbapi.connect(directory, timeout=0.01) as other:
        items.cursor().execute("INSERT INTO items (id) VALUES ('z')")
        reader = other.cursor()
        assert reader.execute("SELECT * FROM items").rowcount == 3
        with pytest.raises(dbapi.OperationalError, match="locked"):
            reader.execute("INSERT INTO items (id) VALUES ('y')")
        items.commit()
        assert reader.execute("SELECT * FROM items").rowcount == 4
        with pytest.raises(dbapi.IntegrityError):
            reader.execute("INSERT INTO items (id) VALUES ('z')")
        reader.execute("INSERT INTO items (id) VALUES ('y')")
    assert items.cursor().execute("SELECT * FROM items").rowcount == 5


def test_concurrent_writers_lose_nothing(items: dbapi.Connection) -> None:
    errors: list[Exception] = []

    def work(worker: int) -> None:
        try:
            for number in range(10):
                with dbapi.connect(items._database.data_dir, timeout=30) as connection:
                    connection.cursor().execute(
                        "INSERT INTO items (id) VALUES (?)", (f"{worker}-{number}",)
                    )
        except Exception as error:
            errors.append(error)

    threads = [threading.Thread(target=work, args=(worker,)) for worker in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert items.cursor().execute("SELECT * FROM items").rowcount == 43


def test_indexes_never_serve_stale_rows(items: dbapi.Connection, tmp_path: Path) -> None:
    cursor = items.cursor()
    with DiskManager(tmp_path / "index.db") as disk:
        index = BPlusTreeIndex(BufferPool(disk, LRUPolicy(16), 16))
        items.executor.build_index("items", "id", index)
        assert cursor.execute("SELECT id FROM items WHERE id = 'a'").fetchall() == [("a",)]
        cursor.execute("INSERT INTO items (id) VALUES ('z')")
        assert cursor.execute("SELECT id FROM items WHERE id = 'z'").fetchall() == [("z",)]


def test_context_manager_and_closed_handles(tmp_dbdata_dir: Path) -> None:
    with pytest.raises(RuntimeError), dbapi.connect(tmp_dbdata_dir) as connection:
        connection.cursor().execute("CREATE TABLE t (a INT)")
        raise RuntimeError
    with dbapi.connect(tmp_dbdata_dir) as connection:
        assert connection.table_names() == []
        cursor = connection.cursor()
        with pytest.raises(dbapi.ProgrammingError):
            cursor.fetchall()
        cursor.close()
        with pytest.raises(dbapi.InterfaceError):
            cursor.execute("SELECT * FROM t")
    connection.close()
    with pytest.raises(dbapi.InterfaceError):
        connection.cursor()


def test_orm_round_trip_survives_restart(tmp_dbdata_dir: Path) -> None:
    engine = open_engine(tmp_dbdata_dir)
    Base.metadata.create_all(engine)
    Base.metadata.create_all(engine)
    with TICKETS_CSV.open(encoding="utf-8", newline="") as stream:
        rows = [row for row, _ in zip(csv.DictReader(stream), range(200), strict=False)]
    with Session(engine) as session, session.begin():
        session.add_all(Ticket(**row) for row in rows)
        session.add(_ticket("X' OR '1'='1", subject=INJECTIONS[1]))
        session.add(
            AgentAction(
                action_id="A1",
                ticket_id="T000004",
                action_type="reply",
                category="billing",
                confidence=0.5,
                needs_human_review=True,
                rationale="r",
                created_at="2025-11-11T13:41:00",
            )
        )
    with engine.begin() as connection:
        connection.execute(
            sa.insert(TicketLabel).values(
                ticket_id="T000004",
                intent="i",
                sentiment="neg",
                category="billing",
                resolution_time_hours=2,
                is_escalated=False,
            )
        )
    engine.dispose()

    script = (
        "import sys\nfrom sqlalchemy import create_engine, select\n"
        "from sqlalchemy.orm import Session\nfrom ticketdesk.models import Ticket\n"
        "with Session(create_engine('dbcore:///' + sys.argv[1])) as s:\n"
        "    t = s.scalars(select(Ticket).where(Ticket.ticket_id == 'T000004')).one()\n"
        "    print(t.ticket_id, t.created_at)\n"
        "assert 'sqlite3' not in sys.modules\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_dbdata_dir)],
        capture_output=True,
        text=True,
        check=True,
    )
    expected = next(row for row in rows if row["ticket_id"] == "T000004")
    assert result.stdout.split() == ["T000004", expected["created_at"]]

    engine = open_engine(tmp_dbdata_dir)
    with Session(engine) as session:
        assert len(session.scalars(sa.select(Ticket)).all()) == 201
        odd = session.get(Ticket, "X' OR '1'='1")
        assert odd is not None and odd.subject == INJECTIONS[1]
        for payload in INJECTIONS:
            assert session.scalars(sa.select(Ticket).where(Ticket.ticket_id == payload)).all() == []
        action = session.get(AgentAction, "A1")
        assert action is not None
        assert (action.cited_article_id, action.needs_human_review) == (None, True)
        label = session.get(TicketLabel, "T000004")
        assert label is not None
        assert (label.resolution_time_hours, label.is_escalated) == (2.0, False)
        swapped = session.execute(
            sa.select(Ticket.product.label("p"), Ticket.channel)
            .where(Ticket.ticket_id.between("T000001", "T000002"))
            .limit(1)
        ).one()
        assert (swapped.p, swapped.channel) == (rows[0]["product"], rows[0]["channel"])
    engine.dispose()


def test_orm_errors_and_rollback(tmp_dbdata_dir: Path) -> None:
    engine = open_engine(tmp_dbdata_dir)
    migrate(engine)
    with Session(engine) as session:
        session.add(_ticket("T1"))
        session.commit()
        session.add(_ticket("T2"))
        session.flush()
        session.rollback()
        assert [t.ticket_id for t in session.scalars(sa.select(Ticket))] == ["T1"]
    with pytest.raises(exc.IntegrityError), Session(engine) as session:
        session.add(_ticket("T1"))
        session.commit()
    with pytest.raises(exc.CompileError), engine.connect() as connection:
        connection.execute(sa.select(sa.column("x y")).select_from(sa.table("tickets")))
    engine.dispose()


def test_multi_table_selects_keep_qualifiers() -> None:
    from dbcore.sqlalchemy_dialect import DBCoreDialect

    statement = sa.select(Ticket.ticket_id, TicketLabel.intent).join(
        TicketLabel, Ticket.ticket_id == TicketLabel.ticket_id
    )
    text = " ".join(str(statement.compile(dialect=DBCoreDialect())).split())
    assert text == (
        "SELECT tickets.ticket_id, ticket_labels.intent FROM tickets "
        "JOIN ticket_labels ON tickets.ticket_id = ticket_labels.ticket_id"
    )


@pytest.mark.parametrize("url", ["dbcore://", "dbcore://host/db", "dbcore:///db?mode=ro"])
def test_malformed_urls(url: str) -> None:
    with pytest.raises(exc.ArgumentError):
        sa.create_engine(url).connect()


def test_migrate_matches_schemas_and_is_idempotent(tmp_dbdata_dir: Path) -> None:
    with dbapi.connect(tmp_dbdata_dir) as connection:
        connection.cursor().execute("CREATE TABLE unrelated (a INT)")
    engine = open_engine(tmp_dbdata_dir)
    assert sorted(migrate(engine)) == sorted(schema.name for schema in ALL_SCHEMAS)
    assert migrate(engine) == []
    catalog = Catalog.load(tmp_dbdata_dir / "catalog.json")
    for schema in ALL_SCHEMAS:
        assert catalog.get_schema(schema.name) == schema
    inspector = sa.inspect(engine)
    assert "unrelated" in inspector.get_table_names()
    assert inspector.has_table("tickets") and not inspector.has_table("nope")
    assert inspector.get_pk_constraint("tickets")["constrained_columns"] == ["ticket_id"]
    assert len(inspector.get_columns("tickets")) == 9
    with pytest.raises(exc.NoSuchTableError):
        inspector.get_columns("nope")
    engine.dispose()


def test_migrate_refuses_changed_tables(tmp_dbdata_dir: Path) -> None:
    with dbapi.connect(tmp_dbdata_dir) as connection:
        connection.cursor().execute("CREATE TABLE customers (customer_id TEXT PRIMARY KEY)")
    engine = open_engine(tmp_dbdata_dir)
    with pytest.raises(NotImplementedError):
        migrate(engine)
    assert sa.inspect(engine).get_table_names() == ["customers"]
    engine.dispose()


def test_alembic_upgrade_command(tmp_path: Path) -> None:
    scripts = tmp_path / "migrations"
    (scripts / "versions").mkdir(parents=True)
    (scripts / "env.py").write_text(
        "from alembic import context\n"
        "context.configure(connection=context.config.attributes['connection'])\n"
        "with context.begin_transaction():\n    context.run_migrations()\n"
    )
    (scripts / "versions" / "one.py").write_text(
        "import sqlalchemy as sa\nfrom alembic import op\n"
        "revision = 'one'\ndown_revision = None\n"
        "def upgrade():\n"
        "    op.create_table('notes', sa.Column('id', sa.String(8), primary_key=True))\n"
    )
    config = Config()
    config.set_main_option("script_location", str(scripts))
    engine = open_engine(tmp_path / "db")
    for _ in range(2):
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
    with engine.connect() as connection:
        assert MigrationContext.configure(connection).get_current_revision() == "one"
        assert sa.inspect(connection).get_table_names() == ["alembic_version", "notes"]
    engine.dispose()
