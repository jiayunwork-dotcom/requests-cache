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
from typing import Collection, Iterator, List, Mapping, Optional, Tuple, Type

from platformdirs import user_cache_dir
from requests import Request, Response

from .._utils import chunkify, get_valid_kwargs
from ..cache_keys import redact_response
from ..models.response import CachedResponse
from ..policy import ExpirationTime
from ..serializers import SerializerType, pickle_serializer
from . import BaseCache, BaseStorage, StrOrPath
from .base import VT
from .vary import (
    VARY_GROUPS_TABLE,
    VARY_META_TABLE,
    VARY_VERSIONS_TABLE,
    VARY_REVISION_KEY,
    VARY_ROW_SEP,
    parse_vary,
    variant_key,
    vary_set_key,
)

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
        multi_version: Keep multiple ``Vary``-qualified versions of a response for the same request
            key, instead of letting them overwrite each other. This mode uses dedicated tables in
            the same SQLite file. All sessions/processes sharing the database must enable it, and
            the file should not be shared with a session using the default single-version mode.
        kwargs: Additional keyword arguments for :py:func:`sqlite3.connect`
    """

    def __init__(
        self,
        db_path: StrOrPath = 'http_cache',
        serializer: Optional[SerializerType] = None,
        safe_clear: bool = False,
        multi_version: bool = False,
        **kwargs,
    ):
        super().__init__(cache_name=str(db_path), **kwargs)
        # Only override serializer if a non-None value is specified
        skwargs = {'serializer': serializer, **kwargs} if serializer else kwargs
        self.safe_clear = safe_clear
        self.multi_version = multi_version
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
        if self.multi_version:
            self._init_vary_tables()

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

    # Multi-version (Vary) mode
    # -------------------------
    #
    # In this mode each response version is stored as its own row in the regular ``responses``
    # table. A version's storage key is the request key plus a canonical token of the Vary-qualified
    # request headers, joined with a separator that cannot appear in a hash key. A separate
    # ``vary_groups`` table records the Vary set currently in effect for each request key, and a
    # companion ``vary_versions`` table records the revision of every stored version. The group's
    # Vary set must change atomically together with the versions of the group, so all writes to
    # these tables happen inside one ``BEGIN IMMEDIATE`` transaction (see ``vary_transaction()``).

    def _init_vary_tables(self):
        """Create the tables used by the multi-version mode"""
        with self.responses._lock, self.responses.connection(commit=True) as con:
            con.execute(
                f'CREATE TABLE IF NOT EXISTS {VARY_GROUPS_TABLE} '
                '(group_key TEXT PRIMARY KEY, vary_set TEXT NOT NULL)'
            )
            con.execute(
                f'CREATE TABLE IF NOT EXISTS {VARY_VERSIONS_TABLE} ('
                '    key TEXT PRIMARY KEY,'
                '    revision INTEGER NOT NULL'
                ')'
            )
            con.execute(
                f'CREATE TABLE IF NOT EXISTS {VARY_META_TABLE} ('
                '    key TEXT PRIMARY KEY,'
                '    value INTEGER NOT NULL'
                ')'
            )

    @staticmethod
    def _version_key(group_key: str, vkey: str) -> str:
        return f'{group_key}{VARY_ROW_SEP}{vkey}'

    def _get_revision(self, con: sqlite3.Connection) -> int:
        """Get the last committed revision number (used to tell whether a write was superseded)"""
        row = con.execute(
            f'SELECT value FROM {VARY_META_TABLE} WHERE key=?', (VARY_REVISION_KEY,)
        ).fetchone()
        return int(row[0]) if row else 0

    def _bump_revision(self, con: sqlite3.Connection) -> int:
        """Increment and persist the commit revision, within an active write transaction"""
        revision = self._get_revision(con) + 1
        con.execute(
            f'INSERT INTO {VARY_META_TABLE} (key, value) VALUES (?, ?) '
            'ON CONFLICT(key) DO UPDATE SET value = excluded.value',
            (VARY_REVISION_KEY, revision),
        )
        return revision

    def _version_revision(self, con: sqlite3.Connection, storage_key: str) -> Optional[int]:
        row = con.execute(
            f'SELECT revision FROM {VARY_VERSIONS_TABLE} WHERE key=?', (storage_key,)
        ).fetchone()
        return int(row[0]) if row else None

    def _store_version(
        self,
        con: sqlite3.Connection,
        storage_key: str,
        serialized: bytes,
        expires_unix: Optional[int],
    ) -> int:
        """Write one version row plus its new revision, inside an open transaction"""
        revision = self._bump_revision(con)
        con.execute(
            f'INSERT OR REPLACE INTO {self.responses.table_name} (key, value, expires) '
            'VALUES (?, ?, ?)',
            (storage_key, serialized, expires_unix),
        )
        con.execute(
            f'INSERT OR REPLACE INTO {VARY_VERSIONS_TABLE} (key, revision) VALUES (?, ?)',
            (storage_key, revision),
        )
        return revision

    def _group_storage_keys(self, con: sqlite3.Connection, group_key: str) -> List[str]:
        prefix = f'{group_key}{VARY_ROW_SEP}'
        return [
            row[0]
            for row in con.execute(
                f'SELECT key FROM {self.responses.table_name} WHERE substr(key, 1, ?) = ?',
                (len(prefix), prefix),
            )
        ]

    def _delete_group_versions(self, con: sqlite3.Connection, group_key: str):
        """Delete every stored version of a group (inside an open transaction)"""
        for key in self._group_storage_keys(con, group_key):
            con.execute(f'DELETE FROM {self.responses.table_name} WHERE key=?', (key,))
            con.execute(f'DELETE FROM {VARY_VERSIONS_TABLE} WHERE key=?', (key,))
        con.execute(f'DELETE FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (group_key,))

    def get_vary_group(self, group_key: str) -> Optional[str]:
        """Get the Vary set currently in effect for a resource, or ``None`` if it has no group"""
        with self.responses.connection() as con:
            row = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (group_key,)
            ).fetchone()
            return row[0] if row else None

    def get_vary_response(
        self,
        group_key: str,
        request_headers: Mapping[str, str],
        default=None,
    ) -> Optional[CachedResponse]:
        """Get the cached version matching the given request headers.

        The version is looked up using the Vary set currently in effect for the group (an empty set
        if the resource is not versioned yet; ``Vary: *`` groups are never stored). Returns
        ``default`` if there is no matching version.
        """
        with self.responses.connection() as con:
            row = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (group_key,)
            ).fetchone()
            vary_set = row[0] if row else vary_set_key(())
            vkey = variant_key(vary_set, request_headers)
            storage_key = self._version_key(group_key, vkey)
            response = self.responses.get(storage_key)
            if response is None:
                return default
            # Not serialized: identifies the exact record that was read, for safe 304 merges
            response.vary_group_key = group_key
            response.vary_set = vary_set
            response.vary_variant_key = vkey
            response.vary_revision = self._version_revision(con, storage_key)
            return response

    @contextmanager
    def vary_transaction(
        self, generation: Optional[int]
    ) -> Iterator[Tuple[bool, sqlite3.Connection]]:
        """Open a serialized write transaction for the multi-version tables.

        ``BEGIN IMMEDIATE`` serializes concurrent writers, so independent processes sharing the
        database commit in the order their writes are performed. The clear barrier (when enabled) is
        checked within the same transaction, so a late response from before a ``clear()`` can never
        be committed. Yields ``(allowed, con)``. No write lock is held while waiting on the network.
        """
        with self.responses._lock:
            con = self._get_connection()
            # Ensure no implicit transaction (opened by an earlier DML statement) is pending
            con.rollback()
            con.execute('BEGIN IMMEDIATE')
            try:
                if self.safe_clear and generation is not None:
                    row = con.execute(
                        f'SELECT value FROM {BARRIER_TABLE} WHERE key=?', (BARRIER_ROW_KEY,)
                    ).fetchone()
                    current = int(row[0]) if row else 0
                    allowed = generation >= current
                else:
                    allowed = True
                yield allowed, con
                con.commit()
            except BaseException:
                con.rollback()
                raise

    def save_vary_response(
        self,
        response: Response,
        cache_key: Optional[str] = None,
        expires: Optional[datetime] = None,
        request_headers: Optional[Mapping[str, str]] = None,
        generation: Optional[int] = None,
    ) -> bool:
        """Save a new response as one version within its Vary group.

        * The Vary set is parsed from the response. If it changed from the set currently in effect,
          every old version is invalidated and the new set takes effect together with the new
          version, in one transaction.
        * With an unchanged set, versions coexist; a later response for the same version replaces
          the earlier one, so the same version resolves to the last committed 200.
        * ``Vary: *`` invalidates the group and stores no body.
        * Redirect responses, and final responses of a redirect chain, are not stored at all (no
          body, no alias).
        * Returns ``False`` only if the response was not storable.
        """
        cache_key = cache_key or self.create_key(response.request)
        # Only a direct GET 200 becomes a version; redirects, redirect chains, and other methods
        # or status codes are never stored (no body, no alias)
        method = getattr(response.request, 'method', None)
        if (
            (method and method.upper() != 'GET')
            or response.status_code != 200
            or _is_redirect(response)
            or getattr(response, 'history', None)
        ):
            logger.debug(f'Not caching response for URL: {response.url}')
            return False

        request_headers = (
            request_headers if request_headers is not None else response.request.headers
        )
        cached_response = CachedResponse.from_response(response, expires=expires)
        cached_response = redact_response(cached_response, self._settings.ignored_parameters)
        serialized = self.responses.serialize(cached_response)
        expires_unix = cached_response.expires_unix

        names, is_any = parse_vary(response.headers.get('Vary'))
        new_set = vary_set_key(names)

        with self.vary_transaction(generation) as (allowed, con):
            if not allowed:
                logger.debug(
                    f'Discarding stale cache write for URL {response.url}; '
                    'a clear() boundary was committed after this request started'
                )
                return True
            current = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (cache_key,)
            ).fetchone()
            if is_any:
                # `Vary: *`: invalidate the whole old group, and store no body
                self._delete_group_versions(con, cache_key)
                self._bump_revision(con)
                return False
            if current is None or current[0] != new_set:
                # The set changed: old versions are all invalidated, and the new set takes effect
                # together with this first version of it
                self._delete_group_versions(con, cache_key)
                con.execute(
                    f'INSERT OR REPLACE INTO {VARY_GROUPS_TABLE} (group_key, vary_set) '
                    'VALUES (?, ?)',
                    (cache_key, new_set),
                )
            # A later 200 for the same version replaces the earlier one, so a version always
            # resolves to the last committed 200
            self._store_version(
                con,
                self._version_key(cache_key, variant_key(new_set, request_headers)),
                serialized,
                expires_unix,
            )
        return True

    def merge_vary_response(
        self,
        cached_response: CachedResponse,
        cache_key: str,
        expires: Optional[datetime],
        generation: Optional[int] = None,
    ) -> bool:
        """Write back a 304 revalidation into the version it was selected from.

        The write only succeeds if the selected record is still the original revision of its group,
        and the group still has the same Vary set; otherwise another write has superseded it, and
        the caller must send an unconditional request. Returns ``True`` if the merge was accepted
        (or intentionally dropped by the clear barrier), ``False`` if the caller must resend.
        """
        expected_set = getattr(cached_response, 'vary_set', None)
        expected_revision = getattr(cached_response, 'vary_revision', None)
        vkey = getattr(cached_response, 'vary_variant_key', None)
        if expected_set is None or expected_revision is None or vkey is None:
            return False
        cached_response.expires = expires
        serialized = self.responses.serialize(cached_response)
        storage_key = self._version_key(cache_key, vkey)

        with self.vary_transaction(generation) as (allowed, con):
            if not allowed:
                return True
            row = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (cache_key,)
            ).fetchone()
            if (
                row is None
                or row[0] != expected_set
                or self._version_revision(con, storage_key) != expected_revision
            ):
                return False
            cached_response.vary_revision = self._store_version(
                con, storage_key, serialized, cached_response.expires_unix
            )
        return True

    def invalidate_vary_group(
        self,
        cache_key: str,
        expected_set: Optional[str],
        expected_revision: Optional[int],
        expected_variant_key: Optional[str] = None,
        generation: Optional[int] = None,
    ) -> bool:
        """Invalidate every version in a group, but only if the selected record is still current.

        Used when a 304 response changes the Vary set or contains ``Vary: *``. Returns ``True`` if
        the group was invalidated (or a stale write was dropped), ``False`` if the selected record
        had already been replaced or deleted.
        """
        if expected_set is None or expected_revision is None or expected_variant_key is None:
            return False
        storage_key = self._version_key(cache_key, expected_variant_key)
        with self.vary_transaction(generation) as (allowed, con):
            if not allowed:
                return True
            row = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (cache_key,)
            ).fetchone()
            if (
                row is None
                or row[0] != expected_set
                or self._version_revision(con, storage_key) != expected_revision
            ):
                return False
            self._delete_group_versions(con, cache_key)
            self._bump_revision(con)
        return True

    def check_vary_revision(
        self,
        cache_key: str,
        expected_set: Optional[str],
        expected_revision: Optional[int],
        expected_variant_key: Optional[str] = None,
    ) -> bool:
        """Check whether the selected record is still the current revision of its group"""
        if expected_set is None or expected_revision is None or expected_variant_key is None:
            return False
        storage_key = self._version_key(cache_key, expected_variant_key)
        with self.responses.connection() as con:
            row = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (cache_key,)
            ).fetchone()
            return (
                row is not None
                and row[0] == expected_set
                and self._version_revision(con, storage_key) == expected_revision
            )

    def delete_vary_version(
        self,
        group_key: str,
        request_headers: Mapping[str, str],
        generation: Optional[int] = None,
    ):
        """Delete only the version matching ``request_headers``, leaving other versions alone.

        Used by the response filter, so filtering out one variant never removes another. If the
        group becomes empty, its Vary set is removed too.
        """
        with self.vary_transaction(generation) as (allowed, con):
            if not allowed:
                return
            row = con.execute(
                f'SELECT vary_set FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (group_key,)
            ).fetchone()
            vary_set = row[0] if row else vary_set_key(())
            storage_key = self._version_key(group_key, variant_key(vary_set, request_headers))
            con.execute(f'DELETE FROM {self.responses.table_name} WHERE key=?', (storage_key,))
            con.execute(f'DELETE FROM {VARY_VERSIONS_TABLE} WHERE key=?', (storage_key,))
            if row and not self._group_storage_keys(con, group_key):
                con.execute(f'DELETE FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (group_key,))
            self._bump_revision(con)

    def clear_vary(self):
        """Delete all multi-version data"""
        with self.vary_transaction(None) as (_, con):
            con.execute(f'DELETE FROM {VARY_GROUPS_TABLE}')
            con.execute(f'DELETE FROM {VARY_VERSIONS_TABLE}')
            self._bump_revision(con)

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

    def get_response(
        self,
        key: str,
        default=None,
        request_headers: Optional[Mapping[str, str]] = None,
    ) -> Optional[CachedResponse]:
        """Retrieve a response from the cache.

        In multi-version mode, the ``Vary``-qualified version matching ``request_headers`` is
        returned; without a matching version, ``default`` is returned (a cache miss).
        """
        if self.multi_version:
            if VARY_ROW_SEP in key:
                # Internal lookup of one version by its storage key
                response = self.responses.get(key)
                return response if response is not None else default
            return self.get_vary_response(key, request_headers or {}, default)
        return super().get_response(key, default, request_headers)

    def save_response(
        self,
        response: Response,
        cache_key: Optional[str] = None,
        expires: Optional[datetime] = None,
        generation: Optional[int] = None,
        request_headers: Optional[Mapping[str, str]] = None,
    ):
        """Save a response to the cache, honoring the clear barrier when enabled.

        The response body and all of its redirect indexes are written in a single transaction, so
        a crash or a discarded (stale) write can never leave only half of them behind. In
        multi-version mode, the response is saved as one ``Vary``-qualified version instead.
        """
        if self.multi_version:
            self.save_vary_response(response, cache_key, expires, request_headers, generation)
            return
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
        In multi-version mode, all ``Vary`` groups and versions are cleared through the same
        generation-aware path.
        """
        if self.multi_version and self.safe_clear:
            # Clear the versions together with the barrier, in one transaction
            with self.vary_transaction(None) as (_, con):
                con.execute(f'DELETE FROM {self.responses.table_name}')
                con.execute(f'DELETE FROM {self.redirects.table_name}')
                con.execute(f'DELETE FROM {VARY_GROUPS_TABLE}')
                con.execute(f'DELETE FROM {VARY_VERSIONS_TABLE}')
                con.execute(
                    f'INSERT INTO {BARRIER_TABLE} (key, value) VALUES (?, 1) '
                    'ON CONFLICT(key) DO UPDATE SET value = value + 1',
                    (BARRIER_ROW_KEY,),
                )
                self._bump_revision(con)
            return

        if not self.safe_clear:
            self._clear_with_rebuild()
            if self.multi_version:
                self.clear_vary()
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
            if self.multi_version:
                self._init_vary_tables()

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
        if self.multi_version:
            self._delete_vary(keys, expired=expired, **kwargs)
            return
        self._delete(*keys, expired=expired, vacuum=vacuum, **kwargs)

    def _delete_vary(
        self,
        keys: Tuple[str, ...],
        expired: bool = False,
        requests=None,
        urls=None,
        invalid: bool = False,
        older_than: ExpirationTime = None,
        **kwargs,
    ):
        """Delete responses in multi-version mode.

        Deleting a request key removes the whole group (all versions and the recorded Vary set).
        Expired/invalid/older-than filters apply to individual versions, after which empty groups
        are pruned.
        """
        target_keys: List[str] = [k for k in keys if VARY_ROW_SEP in k]
        group_keys: List[str] = [k for k in keys if VARY_ROW_SEP not in k]
        if urls:
            requests = list(requests or []) + [Request('GET', url).prepare() for url in urls]
        if requests:
            # Remove the whole group for each matching request
            group_keys += [self.create_key(request) for request in requests]
        if expired or invalid or older_than:
            target_keys += self._filter_vary_version_keys(
                expired=expired, invalid=invalid, older_than=older_than
            )

        with self.vary_transaction(None) as (_, con):
            for key in target_keys:
                con.execute(f'DELETE FROM {self.responses.table_name} WHERE key=?', (key,))
                con.execute(f'DELETE FROM {VARY_VERSIONS_TABLE} WHERE key=?', (key,))
            for group_key in group_keys:
                self._delete_group_versions(con, group_key)
            # Prune groups with no remaining versions
            con.execute(
                f'DELETE FROM {VARY_GROUPS_TABLE} WHERE group_key NOT IN ('
                f'    SELECT DISTINCT substr(key, 1, instr(key, ?) - 1) '
                f'    FROM {self.responses.table_name} WHERE instr(key, ?) > 0'
                ')',
                (VARY_ROW_SEP, VARY_ROW_SEP),
            )
            self._bump_revision(con)

    def _filter_vary_version_keys(
        self,
        expired: bool = False,
        invalid: bool = False,
        older_than: ExpirationTime = None,
    ) -> List[str]:
        """Get version storage keys matching the given conditions"""
        matches: List[str] = []
        now = time()
        for vkey in list(self.responses.keys()):
            response = self.get_response(vkey)
            if (
                expired
                and response is not None
                and response.expires_unix is not None
                and response.expires_unix <= now
            ):
                matches.append(vkey)
            elif invalid and response is None:
                matches.append(vkey)
            elif older_than and response is not None and response.is_older_than(older_than):
                matches.append(vkey)
        return matches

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

    def contains(
        self,
        key: Optional[str] = None,
        request: Optional[object] = None,
        url: Optional[str] = None,
    ) -> bool:
        """Check if the specified request is cached. In multi-version mode, a request key is
        considered cached if any version exists in its group.
        """
        if not self.multi_version:
            return super().contains(key=key, request=request, url=url)
        if url:
            request = Request('GET', url)
        if request and not key:
            key = self.create_key(request)
        if not key:
            return False
        if VARY_ROW_SEP in key:
            return key in self.responses
        with self.responses.connection() as con:
            if con.execute(
                f'SELECT 1 FROM {VARY_GROUPS_TABLE} WHERE group_key=?', (key,)
            ).fetchone():
                return True
        return key in self.responses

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
        if self.multi_version:
            # Version storage keys are derived from the request key; recreating them in place would
            # corrupt the group mapping
            logger.debug('Skipping key recreation in multi-version mode')
            return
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


def _is_redirect(response: Response) -> bool:
    """Check whether a response is a redirect (and would normally generate a redirect alias)"""
    return bool(getattr(response, 'is_redirect', False)) or response.status_code in (
        301,
        302,
        303,
        307,
        308,
    )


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
