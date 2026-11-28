"""SQLite cache backend. For usage details, see :ref:`Backends: SQLite <sqlite>`.

.. automodsumm:: requests_cache.backends.sqlite
   :classes-only:
   :nosignatures:
"""

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime
from logging import getLogger
from os import unlink
from os.path import getsize, isfile
from pathlib import Path
from tempfile import gettempdir
from time import sleep, time
from typing import Collection, Iterator, List, Optional, Tuple, Type

from platformdirs import user_cache_dir
from requests import Response

from .._utils import chunkify, get_valid_kwargs
from ..cache_keys import redact_response
from ..models.response import CachedResponse
from ..policy import ExpirationTime
from ..serializers import SerializerType, pickle_serializer
from . import BaseCache, BaseStorage, StrOrPath
from .base import VT

MEMORY_URI = 'file::memory:?cache=shared'
SQLITE_MAX_VARIABLE_NUMBER = 999
DEFAULT_WRITE_RETRIES = 3
# Persistent table holding the current cache generation; the success of each clear() is recorded
# here as a monotonically increasing generation, making clear() a logical deletion boundary even
# for processes/connections that were already waiting on the network when the clear happened.
BARRIER_TABLE = 'clear_barrier'
BARRIER_ROW_KEY = 'generation'

logger = getLogger(__name__)


class SQLiteCache(BaseCache):
    """SQLite cache backend.

    Args:
        db_path: Database file path
        use_cache_dir: Store database in a user cache directory (e.g., `~/.cache/http_cache.sqlite`)
        use_temp: Store database in a temp directory (e.g., ``/tmp/http_cache.sqlite``)
        use_memory: Store database in memory instead of in a file
        busy_timeout: Timeout in milliseconds for SQLite to wait if a table is locked.
            See `pragma: busy_timeout <https://www.sqlite.org/pragma.html#pragma_busy_timeout>`_
            for details.
        fast_save: Significantly increases cache write performance, but with the possibility of data
            loss. See `pragma: synchronous <https://www.sqlite.org/pragma.html#pragma_synchronous>`_
            for details.
        wal: Use `Write Ahead Logging <https://sqlite.org/wal.html>`_, so readers do not block writers.
        safe_clear: Enable a logical clear barrier. When enabled, :py:meth:`clear` is a generation
            boundary: requests whose cache generation was acquired before a successful clear cannot
            write any response body or redirect index afterwards, even if their response arrives
            late. Requests that acquired their generation after the clear cache normally, including
            new responses for the same cache keys. All sessions/processes sharing this database
            must enable this option.
        kwargs: Additional keyword arguments for :py:func:`sqlite3.connect`
    """

    def __init__(
        self,
        db_path: StrOrPath = 'http_cache',
        serializer: Optional[SerializerType] = None,
        safe_clear: bool = False,
        **kwargs,
    ):
        super().__init__(cache_name=str(db_path), **kwargs)
        # Only override serializer if a non-None value is specified
        skwargs = {'serializer': serializer, **kwargs} if serializer else kwargs
        self.safe_clear = safe_clear
        self.responses: SQLiteDict = SQLiteDict(
            db_path, table_name='responses', safe_clear=safe_clear, **skwargs
        )
        self.redirects: SQLiteDict = SQLiteDict(
            db_path,
            table_name='redirects',
            lock=self.responses._lock,
            serializer=None,
            safe_clear=safe_clear,
            **kwargs,
        )

    @property
    def db_path(self) -> StrOrPath:
        return self.responses.db_path

    def _get_connection(self) -> sqlite3.Connection:
        """Get the shared SQLite connection, opening it first if needed"""
        con = self.responses._connection
        if con is None:
            with self.responses.connection() as opened:
                con = opened
        return con

    # Clear barrier (safe_clear)
    # -------------------------

    def acquire_generation(self) -> Optional[int]:
        """Acquire the current cache generation for a request, before its first cache lookup.

        Returns ``None`` when the clear barrier is disabled; otherwise the generation currently
        persisted in the database, which stays fixed for the whole request (including redirects,
        retries and background revalidations).
        """
        if not self.safe_clear:
            return None
        with self.responses.connection() as con:
            row = con.execute(
                f'SELECT value FROM {BARRIER_TABLE} WHERE key=?', (BARRIER_ROW_KEY,)
            ).fetchone()
            return int(row[0]) if row else 0

    def is_stale_generation(self, generation: Optional[int]) -> bool:
        """Check whether a request's generation predates the latest successful clear.

        ``None`` means the caller is not a barrier-tracked request (e.g. a direct backend call);
        such calls are not considered stale and keep working without the barrier. All requests
        dispatched through :py:class:`~.CachedSession` carry an explicit generation.
        """
        if not self.safe_clear or generation is None:
            return False
        with self.responses.connection() as con:
            row = con.execute(
                f'SELECT value FROM {BARRIER_TABLE} WHERE key=?', (BARRIER_ROW_KEY,)
            ).fetchone()
            current = int(row[0]) if row else 0
        return generation < current

    @contextmanager
    def barrier_transaction(self, generation: Optional[int]) -> Iterator[bool]:
        """Open a write transaction gated by the clear barrier.

        Acquires a reserved write lock first (``BEGIN IMMEDIATE``) and only then compares the
        request's generation against the barrier, so a clear committed between the request's
        generation check and its write cannot be overwritten by a late write. Yields ``True`` if
        the request is still allowed to write, ``False`` if it predates a clear and must drop the
        write. No write lock is held while waiting on the network.
        """
        with self.responses._lock:
            con = self._get_connection()
            if not self.safe_clear:
                yield True
                con.commit()
                return
            # Ensure no implicit transaction (opened by an earlier DML statement) is pending
            con.rollback()
            con.execute('BEGIN IMMEDIATE')
            try:
                row = con.execute(
                    f'SELECT value FROM {BARRIER_TABLE} WHERE key=?', (BARRIER_ROW_KEY,)
                ).fetchone()
                current = int(row[0]) if row else 0
                # An explicit generation older than the barrier is rejected; an untracked caller
                # (generation=None) is not barrier-gated and may write
                allowed = generation is None or generation >= current
                yield allowed
                con.commit()
            except BaseException:
                con.rollback()
                raise

    def save_response(
        self,
        response: Response,
        cache_key: Optional[str] = None,
        expires: Optional[datetime] = None,
        generation: Optional[int] = None,
    ):
        """Save a response to the cache, honoring the clear barrier when enabled.

        The response body and all of its redirect indexes are written in a single transaction, so
        a crash or a discarded (stale) write can never leave only half of them behind.
        """
        cache_key = cache_key or self.create_key(response.request)
        if not self.safe_clear:
            super().save_response(response, cache_key, expires)
            return

        cached_response = CachedResponse.from_response(response, expires=expires)
        cached_response = redact_response(cached_response, self._settings.ignored_parameters)
        redirect_keys = (
            [self.create_key(r.request) for r in response.history]
            if response.history and not cached_response.revalidated
            else []
        )
        serialized = self.responses.serialize(cached_response)
        with self.barrier_transaction(generation) as allowed:
            if not allowed:
                logger.debug(
                    f'Discarding stale cache write for URL {response.url}; '
                    'a clear() boundary was committed after this request started'
                )
                return
            con = self.responses._connection
            con.execute(
                f'INSERT OR REPLACE INTO {self.responses.table_name} '
                '(key, value, expires) VALUES (?, ?, ?)',
                (cache_key, serialized, cached_response.expires_unix),
            )
            for redirect_key in redirect_keys:
                con.execute(
                    f'INSERT OR REPLACE INTO {self.redirects.table_name} (key, value, expires) '
                    'VALUES (?, ?, NULL)',
                    (redirect_key, cache_key),
                )

    def clear(self):
        """Delete all items from the cache.

        With ``safe_clear=True`` this is a logical deletion boundary: all responses and redirect
        indexes are deleted and the persisted generation is incremented in one committed
        transaction (the database file itself is not erased). Without the option the original
        behavior applies, including rebuilding the database file if the cache is corrupted.
        """
        if not self.safe_clear:
            self._clear_with_rebuild()
            return

        with self.responses._lock:
            con = self._get_connection()
            # Ensure no implicit transaction (opened by an earlier DML statement) is pending
            con.rollback()
            con.execute('BEGIN IMMEDIATE')
            try:
                con.execute(f'DELETE FROM {self.responses.table_name}')
                con.execute(f'DELETE FROM {self.redirects.table_name}')
                con.execute(
                    f'INSERT INTO {BARRIER_TABLE} (key, value) VALUES (?, 1) '
                    'ON CONFLICT(key) DO UPDATE SET value = value + 1',
                    (BARRIER_ROW_KEY,),
                )
                con.commit()
            except BaseException:
                con.rollback()
                raise

    def _clear_with_rebuild(self):
        """Original clear behavior: drop tables, and rebuild the cache file on failure"""
        try:
            super().clear()
        except Exception:
            logger.exception('Failed to clear cache')
            if isfile(self.responses.db_path):
                unlink(self.responses.db_path)
            self.responses.init_db()
            self.redirects.init_db()

    # A more efficient SQLite implementation of BaseCache.delete
    def delete(
        self,
        *keys: str,
        expired: bool = False,
        vacuum: bool = True,
        generation: Optional[int] = None,
        **kwargs,
    ):
        """Remove responses from the cache according one or more conditions.

        Args:
            keys: Remove responses with these cache keys
            expired: Remove all expired responses
            vacuum: Vacuum the database after deleting responses to free up disk space
            generation: Request generation acquired before the first cache lookup; when the clear
                barrier is enabled, requests predating a clear() cannot delete newer entries
            kwargs: Additional keyword arguments for :py:meth:`BaseCache.delete`
        """
        # Requests that started before a clear must not remove entries written by requests that
        # started after it; silently drop the deletion instead.
        if self.safe_clear and self.is_stale_generation(generation):
            logger.debug('Discarding stale cache delete; a clear() boundary was committed')
            return
        self._delete(*keys, expired=expired, vacuum=vacuum, **kwargs)

    def _delete(
        self,
        *keys: str,
        expired: bool = False,
        vacuum: bool = True,
        **kwargs,
    ):
        """The original SQLite delete implementation, without generation checks"""
        # If deleting a single key, skip bulk delete + vacuum and ignore any KeyErrors
        if len(keys) == 1:
            try:
                del self.responses[keys[0]]
            except KeyError:
                pass
        # Bulk delete multiple keys and/or all expired responses in SQL
        elif keys:
            self.responses.bulk_delete(keys)
        if expired:
            self._delete_expired()

        # For any remaining conditions, use base implementation
        if kwargs:
            with self.responses._lock:
                return super().delete(**kwargs)
        else:
            self._prune_redirects()

        # Skip vacuuming if only one key was deleted, or if explicitly disabled
        if vacuum and (expired or kwargs or len(keys) > 1):
            self.responses.vacuum()

    def _delete_expired(self):
        """A more efficient implementation of deleting expired responses in SQL"""
        with self.responses._lock, self.responses.connection(commit=True) as con:
            con.execute(
                f'DELETE FROM {self.responses.table_name} WHERE expires <= ?',
                (round(time()),),
            )

    def _prune_redirects(self):
        """A more efficient implementation of removing invalid redirects in SQL"""
        with self.redirects.connection(commit=True) as conn:
            t1 = self.redirects.table_name
            t2 = self.responses.table_name
            conn.execute(
                f'DELETE FROM {t1} WHERE key IN ('
                f'    SELECT {t1}.key FROM {t1}'
                f'    LEFT JOIN {t2} ON {t2}.key = {t1}.value'
                f'    WHERE {t2}.key IS NULL'
                ')'
            )

    def count(self, expired: bool = True) -> int:
        """Count number of responses, optionally excluding expired

        Args:
            expired: Set to ``False`` to count only unexpired responses
        """
        return self.responses.count(expired=expired)

    # A more efficient implementation of BaseCache.filter to make use of indexes
    def filter(
        self,
        valid: bool = True,
        expired: bool = True,
        invalid: bool = False,
        older_than: ExpirationTime = None,
    ) -> Iterator[CachedResponse]:
        if valid and not invalid:
            return self.responses.sorted(expired=expired)
        else:
            return super().filter(
                valid=valid, expired=expired, invalid=invalid, older_than=older_than
            )

    # A more efficient implementation of BaseCache.recreate_keys
    def recreate_keys(self):
        with self.responses.bulk_commit():
            super().recreate_keys()

    def sorted(
        self,
        key: str = 'expires',
        reversed: bool = False,
        limit: Optional[int] = None,
        expired: bool = True,
    ) -> Iterator[CachedResponse]:
        """Get cached responses, with sorting and other query options.

        Args:
            key: Key to sort by; either 'expires', 'size', or 'key'
            reversed: Sort in descending order
            limit: Maximum number of responses to return
            expired: Set to ``False`` to exclude expired responses
        """
        return self.responses.sorted(key, reversed, limit, expired)


class SQLiteDict(BaseStorage):
    """A dictionary-like interface for SQLite"""

    def __init__(
        self,
        db_path: StrOrPath,
        table_name: str = 'http_cache',
        busy_timeout: Optional[int] = None,
        fast_save: bool = False,
        retries: Optional[int] = DEFAULT_WRITE_RETRIES,
        safe_clear: bool = False,
        serializer: Optional[SerializerType] = pickle_serializer,
        use_cache_dir: bool = False,
        use_memory: bool = False,
        use_temp: bool = False,
        wal: bool = False,
        **kwargs,
    ):
        super().__init__(serializer=serializer, **kwargs)
        self._can_commit = True
        self._connection: Optional[sqlite3.Connection] = None
        self._lock = kwargs.pop('lock', threading.RLock())
        self.connection_kwargs = get_valid_kwargs(sqlite_template, kwargs)
        self.connection_kwargs.setdefault('check_same_thread', False)
        if use_memory:
            self.connection_kwargs['uri'] = True
        self.db_path = _get_sqlite_cache_path(db_path, use_cache_dir, use_temp, use_memory)
        self.busy_timeout = busy_timeout
        self.fast_save = fast_save
        # Provisional option: number of times to retry writing if db is locked. Set to 0 to disable.
        self.retries = retries
        self.safe_clear = safe_clear
        self.table_name = table_name
        self.wal = wal
        self.init_db()

    def init_db(self):
        """Initialize the database, if it hasn't already been"""
        self.close()
        with self.connection(commit=True) as con:
            # Add new column to tables created before 1.0
            try:
                con.execute(f'ALTER TABLE {self.table_name} ADD COLUMN expires INTEGER')
            except sqlite3.OperationalError:
                pass

            con.execute(
                f'CREATE TABLE IF NOT EXISTS {self.table_name} ('
                '    key TEXT PRIMARY KEY,'
                '    value BLOB, '
                '    expires INTEGER'
                ')'
            )
            con.execute(f'CREATE INDEX IF NOT EXISTS expires_idx ON {self.table_name}(expires)')

            # Persist the clear barrier alongside the cache tables; this survives connection
            # closes and process restarts, and is never dropped by clear()
            if self.safe_clear:
                con.execute(
                    f'CREATE TABLE IF NOT EXISTS {BARRIER_TABLE} ('
                    '    key TEXT PRIMARY KEY,'
                    '    value INTEGER NOT NULL'
                    ')'
                )

    @contextmanager
    def connection(self, commit=False) -> Iterator[sqlite3.Connection]:
        """Get a thread-local database connection"""
        with self._lock:
            if not self._connection:
                logger.debug(f'Opening connection to {self.db_path}:{self.table_name}')
                self._connection = sqlite3.connect(self.db_path, **self.connection_kwargs)
                # Note: DBAPI doesn't support integer placeholders
                if self.busy_timeout is not None:
                    self._connection.execute(f'PRAGMA busy_timeout={self.busy_timeout}')
                if self.fast_save:
                    self._connection.execute('PRAGMA synchronous=OFF')
                if self.wal:
                    self._connection.execute('PRAGMA journal_mode=WAL')
                # In WAL mode, default to normal sync mode (best balance between safety/performance)
                if self.wal and not self.fast_save:
                    self._connection.execute('PRAGMA synchronous=NORMAL')

        # Multithreaded write operations must be run in serial
        if commit and self._can_commit:
            with self._lock:
                yield self._connection
                self._connection.commit()
        # Read operations can be run in parallel (no lock or COMMIT)
        else:
            yield self._connection

    def close(self):
        """Close any active connections"""
        with self._lock:
            if self._connection:
                self._connection.close()
                self._connection = None

    @contextmanager
    def bulk_commit(self):
        """Insert a large number of records within a single transaction

        Example:

            >>> d1 = SQLiteDict('test')
            >>> with d1.bulk_commit():
            ...     for i in range(1000):
            ...         d1[i] = i * 2

        """
        with self._lock:
            self._can_commit = False
            try:
                yield
                self._connection.commit()
            finally:
                self._can_commit = True

    def __del__(self):
        self.close()

    def __delitem__(self, key):
        with self.connection(commit=True) as con:
            cur = con.execute(f'DELETE FROM {self.table_name} WHERE key=?', (key,))
        if not cur.rowcount:
            raise KeyError

    def __getitem__(self, key):
        with self.connection() as con:
            cur = con.execute(f'SELECT value FROM {self.table_name} WHERE key=?', (key,))
            row = cur.fetchone()
            cur.close()
            if not row:
                raise KeyError(key)

            return self.deserialize(key, row[0])

    def __setitem__(self, key, value):
        if not self.retries:
            self._write(key, value)
            return

        for i in range(self.retries):
            try:
                self._write(key, value)
                return
            # Even with WAL mode, rarely a write may fail with SQLITE_BUSY; if so, retry up to
            # self._retries times. Any other errors will be re-raised.
            except sqlite3.OperationalError as e:
                if 'database is locked' not in str(e):
                    raise
                elif i < self.retries - 1:
                    logger.warning(
                        f'Database is locked in thread {threading.get_ident()}; '
                        f'retrying ({i+1}/{self.retries})'
                    )
                    sleep(0.1)
                # On last retry, log the error and abort the write
                else:
                    logger.error(e)

    def _write(self, key, value):
        # If available, set expiration as a timestamp in unix format
        expires = getattr(value, 'expires_unix', None)
        value = self.serialize(value)
        with self.connection(commit=True) as con:
            con.execute(
                f'INSERT OR REPLACE INTO {self.table_name} (key,value,expires) VALUES (?,?,?)',
                (key, value, expires),
            )

    def __iter__(self):
        with self.connection() as con:
            for row in con.execute(f'SELECT key FROM {self.table_name}'):
                yield row[0]

    def __len__(self):
        return self.count()

    def bulk_delete(self, keys=None, values=None):
        """Delete multiple items from the cache, without raising errors for any missing items.
        Supports deleting by either key or by value.
        """
        if not keys and not values:
            return

        column = 'key' if keys else 'value'
        with self._lock, self.connection(commit=True) as con:
            # Split into small enough chunks for SQLite to handle
            for chunk in chunkify(keys or values, max_size=SQLITE_MAX_VARIABLE_NUMBER):
                marks, args = _format_sequence(chunk)
                statement = f'DELETE FROM {self.table_name} WHERE {column} IN ({marks})'
                con.execute(statement, args)

    def clear(self):
        # In safe-clear mode, delete rows instead of dropping the table; the persistent barrier
        # table is shared and must survive, and callers rely on clear() being a logged boundary
        if self.safe_clear:
            with self._lock, self.connection(commit=True) as con:
                con.execute(f'DELETE FROM {self.table_name}')
            return
        with self._lock:
            with self.connection(commit=True) as con:
                con.execute(f'DROP TABLE IF EXISTS {self.table_name}')
            self.init_db()
            self.vacuum()

    def count(self, expired: bool = True) -> int:
        """Count number of responses, optionally excluding expired"""
        filter_expr = ''
        params: Tuple = ()
        if not expired:
            filter_expr = 'WHERE expires is null or expires > ?'
            params = (time(),)
        query = f'SELECT COUNT(key) FROM {self.table_name} {filter_expr}'

        with self.connection() as con:
            return con.execute(query, params).fetchone()[0]

    def serialize(self, value: VT):
        value = super().serialize(value)
        return sqlite3.Binary(value) if isinstance(value, bytes) else value

    def size(self) -> int:
        """Return the size of the database, in bytes. For an in-memory database, this will be an
        estimate based on page size.
        """
        try:
            return getsize(self.db_path)
        except IOError:
            return self._estimate_size()

    def _estimate_size(self) -> int:
        """Estimate the current size of the database based on page count * size"""
        with self.connection() as conn:
            page_count = conn.execute('PRAGMA page_count').fetchone()[0]
            page_size = conn.execute('PRAGMA page_size').fetchone()[0]
            return page_count * page_size

    def sorted(
        self,
        key: str = 'expires',
        reversed: bool = False,
        limit: Optional[int] = None,
        expired: bool = True,
    ) -> Iterator[CachedResponse]:
        """Get cache values in sorted order; see :py:meth:`.SQLiteCache.sorted` for usage details"""
        # Get sort key, direction, and limit
        if key not in ['expires', 'size', 'key']:
            raise ValueError(f'Invalid sort key: {key}')
        if key == 'size':
            key = 'LENGTH(value)'
        direction = 'DESC' if reversed else 'ASC'
        limit_expr = f'LIMIT {limit}' if limit else ''

        # Filter out expired items, if specified
        filter_expr = ''
        params: Tuple = ()
        if not expired:
            filter_expr = 'WHERE expires is null or expires > ?'
            params = (time(),)

        with self.connection(commit=True) as con:
            for row in con.execute(
                f'SELECT key, value FROM {self.table_name} {filter_expr}'
                f'  ORDER BY {key} {direction} {limit_expr}',
                params,
            ):
                result = self.deserialize(row[0], row[1])
                # Omit any results that can't be deserialized
                if result:
                    yield result

    def vacuum(self):
        with self.connection(commit=True) as con:
            con.execute('VACUUM')


def _format_sequence(values: Collection) -> Tuple[str, List]:
    """Get SQL parameter marks for a sequence-based query"""
    return ','.join(['?'] * len(values)), list(values)


def _get_sqlite_cache_path(
    db_path: StrOrPath, use_cache_dir: bool, use_temp: bool, use_memory: bool = False
) -> StrOrPath:
    """Get a resolved path for a SQLite database file (or memory URI)"""
    # Use an in-memory database, if specified
    db_path = str(db_path)
    if use_memory:
        return MEMORY_URI
    elif ':memory:' in db_path or 'mode=memory' in db_path:
        return db_path

    # Add file extension if not specified
    if not Path(db_path).suffix:
        db_path += '.sqlite'
    return get_cache_path(db_path, use_cache_dir, use_temp)


def get_cache_path(db_path: StrOrPath, use_cache_dir: bool = False, use_temp: bool = False) -> Path:
    """Get a resolved cache path"""
    db_path = Path(db_path)

    # Save to platform-specific temp or user cache directory, if specified
    if use_cache_dir and not db_path.is_absolute():
        db_path = Path(user_cache_dir()) / db_path
    elif use_temp and not db_path.is_absolute():
        db_path = Path(gettempdir()) / db_path

    # Expand relative and user paths (~), make parent dir(s), and better error if parent is a file
    db_path = db_path.expanduser().absolute()
    try:
        db_path.parent.mkdir(parents=True, exist_ok=True)
    except FileExistsError:
        raise FileExistsError(
            f'Parent path exists and is not a directory: {db_path.parent}.'
            'Please either delete the file or choose a different path.'
        ) from None
    return db_path


def sqlite_template(
    timeout: float = 5.0,
    detect_types: int = 0,
    isolation_level: Optional[str] = None,
    check_same_thread: bool = True,
    factory: Optional[Type] = None,
    cached_statements: int = 100,
    uri: bool = False,
):
    """Template function to get an accurate signature for the builtin :py:func:`sqlite3.connect`"""
