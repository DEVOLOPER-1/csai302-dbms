"""PEP 249 exception hierarchy, rooted in ``DbCoreError``."""

from __future__ import annotations

from dbcore.errors import DbCoreError


class Warning(Exception):  # noqa: A001 -- name mandated by PEP 249.
    """Important non-fatal notices."""


class Error(DbCoreError):
    """Base class of every driver error."""


class InterfaceError(Error):
    """Misuse of the driver itself, such as using a closed connection."""


class DatabaseError(Error):
    """Base class of errors reported by the engine."""


class DataError(DatabaseError):
    """A value does not fit its column type or cannot be represented."""


class OperationalError(DatabaseError):
    """Storage failures and lock timeouts."""


class IntegrityError(DatabaseError):
    """NOT NULL or primary-key violations."""


class InternalError(DatabaseError):
    """The engine reached an inconsistent state."""


class ProgrammingError(DatabaseError):
    """Invalid SQL, unknown tables or columns, or wrong parameters."""


class NotSupportedError(DatabaseError):
    """Valid SQL that dbcore does not implement."""
