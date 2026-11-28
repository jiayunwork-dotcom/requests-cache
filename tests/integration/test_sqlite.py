import json
import os
import pickle
import sqlite3
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import timedelta
from os.path import join
from sys import version_info
from tempfile import NamedTemporaryFile, gettempdir
from threading import Thread
from unittest.mock import patch

import pytest
import requests
from platformdirs import user_cache_dir

from requests_cache import CachedSession
from requests_cache.backends import BaseCache, SQLiteCache, SQLiteDict
from requests_cache.backends.sqlite import MEMORY_URI
from requests_cache.backends.vary import vary_set_key
from requests_cache.models import CachedResponse
from requests_cache.policy import utcnow
from tests.conftest import N_ITERATIONS, skip_pypy
from tests.integration.base_cache_test import BaseCacheTest
from tests.integration.base_storage_test import CACHE_NAME, BaseStorageTest


class TestSQLiteDict(BaseStorageTest):
    storage_class = SQLiteDict
    init_kwargs = {'use_temp': True}

    @classmethod
    def teardown_class(cls):
        try:
            os.unlink(f'{CACHE_NAME}.sqlite')
        except Exception:
            pass

    @patch('requests_cache.backends.sqlite.sqlite3')
    def test_connection_kwargs(self, mock_sqlite):
        """A spot check to make sure optional connection kwargs gets passed to connection"""
        cache = self.storage_class('test', use_temp=True, timeout=0.5, invalid_kwarg='???')
        mock_sqlite.connect.assert_called_with(cache.db_path, timeout=0.5, check_same_thread=False)

    def test_use_cache_dir(self):
        relative_path = self.storage_class(CACHE_NAME).db_path
        cache_dir_path = self.storage_class(CACHE_NAME, use_cache_dir=True).db_path
        assert not str(relative_path).startswith(user_cache_dir())
        assert str(cache_dir_path).startswith(user_cache_dir())

    def test_use_temp(self):
        relative_path = self.storage_class(CACHE_NAME).db_path
        temp_path = self.storage_class(CACHE_NAME, use_temp=True).db_path
        assert not str(relative_path).startswith(gettempdir())
        assert str(temp_path).startswith(gettempdir())

    def test_use_memory(self):
        cache = self.init_cache(use_memory=True)
        assert cache.db_path == MEMORY_URI
        for i in range(20):
            cache[f'key_{i}'] = f'value_{i}'
        for i in range(5):
            del cache[f'key_{i}']

        assert len(cache) == 15
        assert set(cache.keys()) == {f'key_{i}' for i in range(5, 20)}
        assert set(cache.values()) == {f'value_{i}' for i in range(5, 20)}

        cache.clear()
        assert len(cache) == 0

    def test_use_memory__uri(self):
        assert self.init_cache(':memory:').db_path == ':memory:'

    def test_non_dir_parent_exists(self):
        """Expect a custom error message if a parent path already exists but isn't a directory"""
        with NamedTemporaryFile() as tmp:
            with pytest.raises(FileExistsError) as exc_info:
                self.storage_class(join(tmp.name, 'invalid_path'))
                assert 'not a directory' in str(exc_info.value)

    def test_bulk_commit(self):
        cache = self.init_cache()
        with cache.bulk_commit():
            pass

        n_items = 1000
        with cache.bulk_commit():
            for i in range(n_items):
                cache[f'key_{i}'] = f'value_{i}'
        assert set(cache.keys()) == {f'key_{i}' for i in range(n_items)}
        assert set(cache.values()) == {f'value_{i}' for i in range(n_items)}

    def test_bulk_delete__chunked(self):
        """When deleting more items than SQLite can handle in a single statement, it should be
        chunked into multiple smaller statements
        """
        # Populate the cache with more items than can fit in a single delete statement
        cache = self.init_cache()
        with cache.bulk_commit():
            for i in range(2000):
                cache[f'key_{i}'] = f'value_{i}'

        keys = list(cache.keys())

        # First pass to ensure that bulk_delete is split across three statements
        with patch.object(cache, 'connection') as mock_connection:
            con = mock_connection().__enter__.return_value
            cache.bulk_delete(keys)
            assert con.execute.call_count == 3

        # Second pass to actually delete keys and make sure it doesn't explode
        cache.bulk_delete(keys)
        assert len(cache) == 0

    def test_bulk_commit__noop(self):
        def do_noop_bulk(cache):
            with cache.bulk_commit():
                pass
            del cache

        cache = self.init_cache()
        thread = Thread(target=do_noop_bulk, args=(cache,))
        thread.start()
        thread.join()

        # make sure connection is not closed by the thread
        cache['key_1'] = 'value_1'
        assert list(cache.keys()) == ['key_1']

    def test_switch_commit(self):
        cache = self.init_cache()
        cache['key_1'] = 'value_1'
        cache = self.init_cache(clear=False)
        assert 'key_1' in cache

        cache._can_commit = False
        cache['key_2'] = 'value_2'

        cache = self.init_cache(clear=False)
        assert 2 not in cache
        assert cache._can_commit is True

    @skip_pypy
    @pytest.mark.parametrize('kwargs', [{'busy_timeout': 5}, {'fast_save': True}, {'wal': True}])
    def test_pragma(self, kwargs):
        """Test settings that make additional PRAGMA statements"""
        cache_1 = self.init_cache('cache_1', **kwargs)
        cache_2 = self.init_cache('cache_2', **kwargs)

        n = 500
        for i in range(n):
            cache_1[f'key_{i}'] = f'value_{i}'
            cache_2[f'key_{i*2}'] = f'value_{i}'

        assert set(cache_1.keys()) == {f'key_{i}' for i in range(n)}
        assert set(cache_2.values()) == {f'value_{i}' for i in range(n)}

    def test_busy_timeout(self):
        cache = self.init_cache(busy_timeout=5)
        with cache.connection() as con:
            r = con.execute('PRAGMA busy_timeout').fetchone()
            assert r[0] == 5

    def test_wal_sync_mode(self):
        # Should default to 'NORMAL' (1)
        cache = self.init_cache(wal=True)
        with cache.connection() as con:
            r = con.execute('PRAGMA synchronous').fetchone()
            assert r[0] == 1

        # Not recommended, but should still work
        cache = self.init_cache(wal=True, fast_save=True)
        with cache.connection() as con:
            r = con.execute('PRAGMA synchronous').fetchone()
            assert r[0] == 0

    def test_write_retry(self):
        cache = self.init_cache()
        locked_error = sqlite3.OperationalError('database is locked')
        with patch.object(cache, '_write', side_effect=[locked_error, 1]) as mock_write:
            cache['key_1'] = 'value_1'
            assert mock_write.call_count == 2

    def test_write_retry__exceeded_retries(self):
        cache = self.init_cache()
        locked_error = sqlite3.OperationalError('database is locked')

        with patch.object(cache, '_write', side_effect=locked_error) as mock_write:
            cache['key_1'] = 'value_1'
            assert mock_write.call_count == 3
            assert 'key_1' not in cache

        # Set a custom number of retries
        cache = self.init_cache(retries=5)
        with patch.object(cache, '_write', side_effect=locked_error) as mock_write:
            cache['key_1'] = 'value_1'
            assert mock_write.call_count == 5

        # Set retries to 0 to disable retrying
        cache = self.init_cache(retries=0)
        with patch.object(cache, '_write', side_effect=locked_error) as mock_write:
            with pytest.raises(sqlite3.OperationalError):
                cache['key_1'] = 'value_1'
            assert mock_write.call_count == 1

        # Expect no change to behavior if retrying is disabled and there are no errors
        cache['key_1'] = 'value_1'
        assert 'key_1' in cache

    def test_write_retry__other_errors(self):
        """Errors other than 'OperationalError: database is locked' should not be retried"""
        cache = self.init_cache()

        error_1 = sqlite3.OperationalError('no more rows available')
        with patch.object(cache, '_write', side_effect=error_1):
            with pytest.raises(sqlite3.OperationalError):
                cache['key_1'] = 'value_1'

        error_2 = sqlite3.DatabaseError('hard drive is on fire')
        with patch.object(cache, '_write', side_effect=error_2):
            with pytest.raises(sqlite3.DatabaseError):
                cache['key_1'] = 'value_1'

    @skip_pypy
    @pytest.mark.parametrize('limit', [None, 50])
    def test_sorted__by_size(self, limit):
        cache = self.init_cache()

        # Insert items with decreasing size
        for i in range(100):
            suffix = 'padding' * (100 - i)
            cache[f'key_{i}'] = f'value_{i}_{suffix}'

        # Sorted items should be in ascending order by size
        items = list(cache.sorted(key='size'))
        assert len(items) == limit or 100

        prev_item = None
        for item in items:
            assert prev_item is None or len(prev_item) > len(item)

    @skip_pypy
    def test_sorted__reversed(self):
        cache = self.init_cache()

        for i in range(100):
            cache[f'key_{i+1:03}'] = f'value_{i+1}'

        items = list(cache.sorted(key='key', reversed=True))
        assert len(items) == 100
        for i, item in enumerate(items):
            assert item == f'value_{100-i}'

    @skip_pypy
    def test_sorted__invalid_sort_key(self):
        cache = self.init_cache()
        cache['key_1'] = 'value_1'
        with pytest.raises(ValueError):
            list(cache.sorted(key='invalid_key'))

    @skip_pypy
    @pytest.mark.parametrize('limit', [None, 50])
    def test_sorted__by_expires(self, limit):
        cache = self.init_cache()
        now = utcnow()

        # Insert items with decreasing expiration time
        for i in range(100):
            response = CachedResponse(expires=now + timedelta(seconds=101 - i))
            cache[f'key_{i}'] = response

        # Sorted items should be in ascending order by expiration time
        items = list(cache.sorted(key='expires'))
        assert len(items) == limit or 100

        prev_item = None
        for item in items:
            assert prev_item is None or prev_item.expires < item.expires

    @skip_pypy
    def test_sorted__exclude_expired(self):
        cache = self.init_cache()
        now = utcnow()

        # Make only odd numbered items expired
        for i in range(100):
            delta = 101 - i
            if i % 2 == 1:
                delta -= 101

            response = CachedResponse(status_code=i, expires=now + timedelta(seconds=delta))
            cache[f'key_{i}'] = response

        # Items should only include unexpired (even numbered) items, and still be in sorted order
        items = list(cache.sorted(key='expires', expired=False))
        assert len(items) == 50
        prev_item = None

        for item in items:
            assert prev_item is None or prev_item.expires < item.expires
            assert item.status_code % 2 == 0

    @skip_pypy
    def test_sorted__error(self):
        """sorted() should handle deserialization errors and not return invalid responses"""

        class BadSerializer:
            def loads(self, value):
                response = pickle.loads(value)
                if response.cache_key == 'key_42':
                    raise pickle.PickleError()
                return response

            def dumps(self, value):
                return pickle.dumps(value)

        cache = self.init_cache(serializer=BadSerializer())

        for i in range(100):
            response = CachedResponse(status_code=i)
            response.cache_key = f'key_{i}'
            cache[f'key_{i}'] = response

        # Items should only include unexpired (even numbered) items, and still be in sorted order
        items = list(cache.sorted())
        assert len(items) == 99

    @pytest.mark.parametrize(
        'db_path, use_temp',
        [
            ('filesize_test', True),
            (':memory:', False),
        ],
    )
    def test_size(self, db_path, use_temp):
        """Test approximate expected size of a database, for both file-based and in-memory databases"""
        cache = self.init_cache(db_path, use_temp=use_temp)
        for i in range(100):
            cache[f'key_{i}'] = f'value_{i}'
        assert 10000 < cache.size() < 200000


class TestSQLiteCache(BaseCacheTest):
    backend_class = SQLiteCache
    init_kwargs = {'use_temp': True}

    @classmethod
    def teardown_class(cls):
        try:
            os.unlink(CACHE_NAME)
        except Exception:
            pass

    @patch.object(BaseCache, 'clear', side_effect=IOError)
    @patch('requests_cache.backends.sqlite.unlink', side_effect=os.unlink)
    def test_clear__failure(self, mock_unlink, mock_clear):
        """When a corrupted cache prevents a normal DROP TABLE, clear() should still succeed"""
        session = self.init_session(clear=False)
        session.cache.responses['key_1'] = 'value_1'
        session.cache.clear()

        assert len(session.cache.responses) == 0
        assert mock_unlink.call_count == 1

    @patch.object(BaseCache, 'clear', side_effect=IOError)
    def test_clear__file_already_deleted(self, mock_clear):
        session = self.init_session(clear=False)
        session.cache.responses['key_1'] = 'value_1'
        os.unlink(session.cache.responses.db_path)
        session.cache.clear()

        assert len(session.cache.responses) == 0

    def test_db_path(self):
        """This is just provided as an alias, since both requests and redirects share the same db
        file
        """
        session = self.init_session()
        assert session.cache.db_path == session.cache.responses.db_path

    def test_count(self):
        """count() should work the same as len(), but with the option to exclude expired responses"""
        session = self.init_session()
        now = utcnow()
        session.cache.responses['key_1'] = CachedResponse(expires=now + timedelta(1))
        session.cache.responses['key_2'] = CachedResponse(expires=now - timedelta(1))

        assert session.cache.count() == 2
        assert session.cache.count(expired=False) == 1

    def test_delete__single_key(self):
        """Vacuum should not be used after delete if there is only a single key"""
        session = self.init_session()
        session.cache.responses['key_1'] = 'value_1'

        with patch.object(SQLiteDict, 'vacuum') as mock_vacuum:
            session.cache.delete('key_1')
            mock_vacuum.assert_not_called()

    def test_delete__skip_vacuum(self):
        """Vacuum should not be used after delete if disabled"""
        session = self.init_session()
        session.cache.responses['key_1'] = 'value_1'
        session.cache.responses['key_2'] = 'value_2'

        with patch.object(SQLiteDict, 'vacuum') as mock_vacuum:
            session.cache.delete('key_1', 'key_2', vacuum=False)
            mock_vacuum.assert_not_called()

    @patch.object(SQLiteDict, 'sorted')
    def test_filter__expired(self, mock_sorted):
        """Filtering by expired should use a more efficient SQL query"""
        session = self.init_session()

        session.cache.filter()
        mock_sorted.assert_called_with(expired=True)

        session.cache.filter(expired=False)
        mock_sorted.assert_called_with(expired=False)

    def test_sorted(self):
        """Test wrapper method for SQLiteDict.sorted(), with all arguments combined"""
        session = self.init_session(clear=False)
        now = utcnow()

        # Insert items with decreasing expiration time
        for i in range(500):
            delta = 1000 - i
            if i > 400:
                delta -= 2000

            response = CachedResponse(status_code=i, expires=now + timedelta(seconds=delta))
            session.cache.responses[f'key_{i}'] = response

        # Sorted items should be in ascending order by expiration time
        items = list(session.cache.sorted(key='expires', expired=False, reversed=True, limit=100))
        assert len(items) == 100

        prev_item = None
        for item in items:
            assert prev_item is None or prev_item.expires < item.expires
            assert item.cache_key
            assert not item.is_expired

    # TODO: Remove after fixing issue with SQLite multiprocessing on python 3.12
    @pytest.mark.parametrize('executor_class', [ThreadPoolExecutor, ProcessPoolExecutor])
    @pytest.mark.parametrize('iteration', range(N_ITERATIONS))
    def test_concurrency(self, iteration, executor_class):
        if version_info >= (3, 12):
            pytest.xfail('Concurrent usage of SQLite backend is not yet supported on python 3.12')
        super().test_concurrency(iteration, executor_class)


class TestSQLiteSafeClear:
    """Storage-level tests for the safe_clear logical clear barrier"""

    def init_cache(self, tmp_path, name='safe.sqlite'):
        return SQLiteCache(str(tmp_path / name), safe_clear=True)

    def test_barrier_table_created_and_persists(self, tmp_path):
        cache = self.init_cache(tmp_path)
        with cache.responses.connection() as con:
            tables = {
                row[0]
                for row in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
        assert 'clear_barrier' in tables
        # Initial generation is 0 even before any clear
        assert cache.acquire_generation() == 0
        cache.clear()
        cache.close()

        # Reopening keeps the barrier table and generation
        reopened = self.init_cache(tmp_path)
        assert reopened.acquire_generation() == 1
        assert not reopened.is_stale_generation(1)
        assert reopened.is_stale_generation(0)

    def test_clear_is_logical_and_repeatable(self, tmp_path):
        cache = self.init_cache(tmp_path)
        cache.responses['k'] = CachedResponse()
        cache.redirects['r'] = 'k'
        cache.clear()
        assert len(cache.responses) == 0
        assert len(cache.redirects) == 0

        # Consecutive clears each form a valid boundary; barrier table is never dropped
        cache.clear()
        assert cache.acquire_generation() == 2
        with cache.responses.connection() as con:
            tables = {
                row[0]
                for row in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
        assert {'responses', 'redirects', 'clear_barrier'} <= tables

    def test_stale_write_dropped_inside_transaction(self, tmp_path):
        """barrier_transaction rejects stale generations without touching newer entries"""
        cache = self.init_cache(tmp_path)
        assert cache.acquire_generation() == 0

        # A request holding generation 0 is in flight; a clear bumps the generation to 1, then a
        # newer request writes an entry that the old request must not be able to clobber
        cache.clear()
        cache.responses['new_key'] = self._make_cached_response(201)
        assert cache.acquire_generation() == 1

        # The old request's late write is rejected, and the newer entry survives
        with cache.barrier_transaction(generation=0) as allowed:
            assert allowed is False
        assert cache.responses['new_key'].status_code == 201

        # A request with the current generation may write (and overwrites same keys normally)
        with cache.barrier_transaction(generation=1) as allowed:
            assert allowed is True
            con = cache.responses._connection
            con.execute(
                'INSERT OR REPLACE INTO responses (key, value, expires) VALUES (?, ?, NULL)',
                ('another', cache.responses.serialize(self._make_cached_response(202))),
            )
        assert cache.responses['another'].status_code == 202

    def test_save_response_atomic_with_redirects(self, tmp_path):
        """Body and all redirect indexes commit in one transaction; stale gen saves neither"""
        cache = self.init_cache(tmp_path)
        response = self._make_real_response('mock://r', 'mock://t')

        # Current generation: full save of body and redirect alias
        cache.save_response(response, cache_key='target_key', generation=0)
        assert 'target_key' in cache.responses
        assert len(cache.redirects) == 1

        # After a clear, a stale generation saves nothing at all
        cache.clear()
        assert len(cache.responses) == 0 and len(cache.redirects) == 0
        cache.save_response(response, cache_key='target_key', generation=0)
        assert len(cache.responses) == 0 and len(cache.redirects) == 0

    @staticmethod
    def _make_cached_response(status_code):
        return CachedResponse(status_code=status_code)

    @staticmethod
    def _make_real_response(redirect_url, target_url):
        """Build a real (serializable) redirect response via a mocked adapter"""
        import requests_mock

        session = CachedSession(backend=SQLiteCache(use_memory=True))
        adapter = requests_mock.Adapter()
        session.mount('mock://', adapter)
        adapter.register_uri(
            'GET', redirect_url, headers={'Location': target_url}, status_code=302
        )
        adapter.register_uri('GET', target_url, text='target body')
        return session.get(redirect_url)

    def test_delete_respects_generation(self, tmp_path):
        """A stale request's delete must not remove a post-clear entry"""
        cache = self.init_cache(tmp_path)
        cache.responses['keep'] = CachedResponse()
        cache.clear()
        # Newer request (generation 1) repopulates the same key
        cache.responses['keep'] = CachedResponse()

        # Old request (generation 0) tries to delete; it must be dropped silently
        cache.delete('keep', generation=0)
        assert 'keep' in cache.responses

        # A current-generation delete works normally
        cache.delete('keep', generation=1)
        assert 'keep' not in cache.responses

    def test_disabled_backend_has_no_barrier(self, tmp_path):
        """Without safe_clear the backend behaves exactly as before"""
        cache = SQLiteCache(str(tmp_path / 'plain.sqlite'))
        assert cache.acquire_generation() is None
        assert cache.is_stale_generation(None) is False
        cache.responses['k'] = CachedResponse()
        cache.clear()  # Original DROP TABLE + vacuum path
        assert len(cache.responses) == 0
        with cache.responses.connection() as con:
            tables = {
                row[0]
                for row in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
        assert 'clear_barrier' not in tables


class TestSQLiteMultiVersion:
    """Integration tests for the SQLite multi-version (Vary) cache mode, using the shared
    requests-mock fixtures."""

    def init_session(self, tmp_path, name='mv.sqlite', **kwargs):
        backend = SQLiteCache(str(tmp_path / name), multi_version=True, **kwargs)
        return CachedSession(backend=backend, allowable_methods=['GET'])

    def test_vary_versions_coexist_and_persist(self, tmp_path):
        session = self.init_session(tmp_path)
        from tests.conftest import MOCKED_URL_VARY, mount_mock_adapter

        mount_mock_adapter(session)
        h_json = {'Accept': 'application/json'}
        h_text = {'Accept': 'text/plain'}

        assert session.get(MOCKED_URL_VARY, headers=h_json).from_cache is False
        assert session.get(MOCKED_URL_VARY, headers=h_text).from_cache is False
        session.close()

        reopened = self.init_session(tmp_path)
        mount_mock_adapter(reopened)
        # Both versions are still present after reopening the database file
        assert reopened.get(MOCKED_URL_VARY, headers=h_json).from_cache is True
        assert reopened.get(MOCKED_URL_VARY, headers=h_text).from_cache is True
        reopened.close()

    def test_disabled_sessions_use_original_behavior(self, tmp_path):
        """A session without multi_version on the same file is unaffected (single response)"""
        backend = SQLiteCache(str(tmp_path / 'plain.sqlite'))
        session = CachedSession(backend=backend)
        from tests.conftest import MOCKED_URL_VARY, mount_mock_adapter

        mount_mock_adapter(session)
        session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'})
        # Default behavior: alternating the header overwrites and misses
        assert session.get(MOCKED_URL_VARY, headers={'Accept': 'text/plain'}).from_cache is False
        assert backend.multi_version is False

    def test_shared_processes_commit_order(self, tmp_path):
        """Two processes sharing the file: the later committed Vary set is the final one"""
        import multiprocessing as mp

        db_path = str(tmp_path / 'shared.sqlite')
        barrier = mp.Barrier(2)
        processes = [
            mp.Process(
                target=_write_variant_in_process,
                args=(db_path, 'Accept', 'Accept', 'json', barrier),
            ),
            mp.Process(
                target=_write_variant_in_process,
                args=(db_path, 'Accept-Language', 'Accept-Language', 'en', barrier),
            ),
        ]
        for p in processes:
            p.start()
        for p in processes:
            p.join(30)

        backend = SQLiteCache(db_path, multi_version=True)
        group = backend.get_vary_group(backend.create_key(requests.Request('GET', 'mock://x/v')))
        # One of the two groups won; it is persisted and internally consistent
        assert group in (vary_set_key(['accept']), vary_set_key(['accept-language']))
        versions = list(backend.responses.keys())
        assert len(versions) == 1
        # The stored version's field name matches the recorded Vary set
        variant = json.loads(versions[0].split('\x1e', 1)[1])
        assert [entry[0] for entry in variant] == json.loads(group)


def _write_variant_in_process(db_path, vary, header_name, header_value, barrier):
    """Module-level worker so it can be pickled by multiprocessing"""
    import requests_mock

    backend = SQLiteCache(db_path, multi_version=True)
    session = CachedSession(backend=backend)
    adapter = requests_mock.Adapter()
    session.mount('mock://', adapter)

    def callback(request, context):
        context.headers['Vary'] = vary
        return f'{vary}:{header_value}'

    adapter.register_uri('GET', 'mock://x/v', text=callback)
    barrier.wait(10)
    session.get('mock://x/v', headers={header_name: header_value}, force_refresh=True)
    session.close()
