"""Multi-process tests for the SQLite ``safe_clear`` clear barrier.

These tests follow the process-based testing style of ``test_sqlite.py``: each worker process
opens its own ``SQLiteCache`` (and ``CachedSession``) against the same database file, with
explicit synchronization events arranging a clear while another process is still waiting on the
network. A simulated HTTP server (stdlib only) provides the controllable pause point.
"""

import json
import multiprocessing as mp
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from requests_cache import CachedSession, SQLiteCache


class _Handler(BaseHTTPRequestHandler):
    """Minimal HTTP server whose responses block until a per-URL event is set"""

    events = {}

    def do_GET(self):
        entry = self.events.get(self.path)
        if entry is not None:
            started, release = entry
            # Pause point: the request is in flight, but no response has been sent yet
            started.set()
            release.wait(30)
        body = json.dumps({'path': self.path}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def _start_server(events):
    server = ThreadingHTTPServer(('127.0.0.1', 0), _Handler)
    _Handler.events = events
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def _open_session(db_path):
    """Every process sharing the database must enable safe_clear"""
    backend = SQLiteCache(db_path, safe_clear=True)
    return CachedSession(backend=backend), backend


def _old_requester(db_path, base_url, path, request_started, release_response, result):
    """Process A: start a request, block on the network, then accept a late response"""
    session, backend = _open_session(db_path)
    try:
        url = f'{base_url}{path}'

        def run():
            result['response'] = session.get(url).json()

        thread = Thread(target=run)
        thread.start()
        request_started.wait(10)
        # The clear happens in another process while we wait
        release_response.wait(10)
        thread.join(10)
        result['contains_after_write'] = backend.contains(url=url)
    finally:
        session.close()


def _clearer(db_path, request_started, can_clear, clear_done, result):
    """Process B: wait until A's request is in flight, then clear twice"""
    backend = SQLiteCache(db_path, safe_clear=True)
    try:
        request_started.wait(10)
        can_clear.wait(10)
        backend.clear()
        result['generation_after_first_clear'] = backend.acquire_generation()
        backend.clear()
        result['generation_after_second_clear'] = backend.acquire_generation()
        clear_done.set()
    finally:
        backend.close()


def _new_requester(db_path, base_url, path, clear_done, result):
    """Process C: only starts after the clear; must cache normally under a fresh generation"""
    clear_done.wait(10)
    session, backend = _open_session(db_path)
    try:
        url = f'{base_url}{path}'
        first = session.get(url)
        second = session.get(url)
        result['new_first_from_cache'] = first.from_cache
        result['new_second_from_cache'] = second.from_cache
        result['new_contains'] = backend.contains(url=url)
        result['new_generation'] = backend.acquire_generation()
    finally:
        session.close()


def _reopen_checker(db_path, clear_done, result):
    """Process D: reopen the database after the clear and verify the barrier persisted"""
    clear_done.wait(10)
    backend = SQLiteCache(db_path, safe_clear=True)
    try:
        result['reopened_generation'] = backend.acquire_generation()
        result['stale_zero_is_rejected'] = backend.is_stale_generation(0)
    finally:
        backend.close()


@pytest.mark.skipif(
    os.environ.get('CI') == 'true' and os.environ.get('SKIP_MP_SQLITE') == '1',
    reason='Multi-process SQLite tests opt out via SKIP_MP_SQLITE',
)
def test_safe_clear__multiprocess_late_write(tmp_path):
    """The clear barrier holds across independent processes sharing one SQLite file"""
    ctx = mp.get_context('spawn') if os.name == 'nt' else mp.get_context('fork')
    db_path = str(tmp_path / 'mp_cache.sqlite')
    manager = ctx.Manager()
    events = manager.dict()
    request_started = manager.Event()
    release_response = manager.Event()
    can_clear = manager.Event()
    clear_done = manager.Event()
    events['/old'] = (request_started, release_response)

    server = _start_server(events)
    base_url = f'http://127.0.0.1:{server.server_port}'
    try:
        # Seed the cache so there is pre-clear content
        seed_session, seed_backend = _open_session(db_path)
        seed_session.get(f'{base_url}/seed')
        assert seed_backend.contains(url=f'{base_url}/seed')
        seed_session.close()

        old_result = manager.dict()
        clear_result = manager.dict()
        new_result = manager.dict()
        reopen_result = manager.dict()

        old_proc = ctx.Process(
            target=_old_requester,
            args=(db_path, base_url, '/old', request_started, release_response, old_result),
        )
        clear_proc = ctx.Process(
            target=_clearer,
            args=(db_path, request_started, can_clear, clear_done, clear_result),
        )
        new_proc = ctx.Process(
            target=_new_requester,
            args=(db_path, base_url, '/new', clear_done, new_result),
        )
        reopen_proc = ctx.Process(
            target=_reopen_checker, args=(db_path, clear_done, reopen_result)
        )

        old_proc.start()
        clear_proc.start()
        # Let the old request reach its network pause, then authorize the clear
        assert request_started.wait(10)
        can_clear.set()
        assert clear_done.wait(10)
        clear_proc.join(10)

        # Post-clear processes: a fresh request caches, and a reopened backend keeps the barrier
        new_proc.start()
        reopen_proc.start()
        new_proc.join(10)
        reopen_proc.join(10)

        # Now release the old process's late response
        release_response.set()
        old_proc.join(10)

        assert old_proc.exitcode == 0
        assert clear_proc.exitcode == 0
        assert new_proc.exitcode == 0
        assert reopen_proc.exitcode == 0

        # Snapshot manager-backed results while the manager is still alive
        results = {
            'first_clear': clear_result['generation_after_first_clear'],
            'second_clear': clear_result['generation_after_second_clear'],
            'old_contains': old_result['contains_after_write'],
            'new_first_from_cache': new_result['new_first_from_cache'],
            'new_second_from_cache': new_result['new_second_from_cache'],
            'new_contains': new_result['new_contains'],
            'new_generation': new_result['new_generation'],
            'reopened_generation': reopen_result['reopened_generation'],
            'stale_zero_rejected': reopen_result['stale_zero_is_rejected'],
        }
    finally:
        server.shutdown()
        manager.shutdown()

    # Two consecutive clears each form a boundary
    assert results['first_clear'] == 1
    assert results['second_clear'] == 2

    # The late write from the pre-clear process was dropped, even in its own reopened view
    assert results['old_contains'] is False

    # The post-clear process caches normally (first request network, second from cache)
    assert results['new_first_from_cache'] is False
    assert results['new_second_from_cache'] is True
    assert results['new_contains'] is True
    assert results['new_generation'] == 2

    # The barrier persists through close/reopen: generation 0 stays rejected everywhere
    assert results['reopened_generation'] == 2
    assert results['stale_zero_rejected'] is True

    # Final verification from a brand new backend in this process: old content gone, new kept
    final = SQLiteCache(db_path, safe_clear=True)
    try:
        assert not final.contains(url=f'{base_url}/seed')
        assert not final.contains(url=f'{base_url}/old')
        assert final.contains(url=f'{base_url}/new')
        assert final.acquire_generation() == 2
    finally:
        final.close()


def test_safe_clear__multiprocess_two_clears_are_separate_boundaries(tmp_path):
    """Consecutive clears in different processes both take effect and keep incrementing"""
    db_path = str(tmp_path / 'mp_cache_2.sqlite')

    ctx = mp.get_context('fork')
    manager = ctx.Manager()
    r1, r2 = manager.dict(), manager.dict()
    p1 = ctx.Process(target=_clear_worker, args=(db_path, 1, r1))
    p2 = ctx.Process(target=_clear_worker, args=(db_path, 2, r2))
    p1.start()
    p1.join(10)
    p2.start()
    p2.join(10)
    assert p1.exitcode == 0 and p2.exitcode == 0
    # Read results through the manager while it is still alive
    generation_1, generation_2 = r1['generation'], r2['generation']
    manager.shutdown()

    backend = SQLiteCache(db_path, safe_clear=True)
    try:
        assert generation_1 == 1
        assert generation_2 == 3
        assert backend.acquire_generation() == 3
    finally:
        backend.close()


def _clear_worker(db_path, clear_count, result):
    """Module-scope worker (importable in forked processes) that clears N times"""
    backend = SQLiteCache(db_path, safe_clear=True)
    try:
        for _ in range(clear_count):
            backend.clear()
        result['generation'] = backend.acquire_generation()
    finally:
        backend.close()
