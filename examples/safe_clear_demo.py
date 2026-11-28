"""Terminal demo for the SQLite ``safe_clear`` clear barrier.

Run with the project virtualenv, e.g.::

    .venv/bin/python examples/safe_clear_demo.py

The demo uses only the standard library + requests_cache: a background request is held on a
controllable pause point while ``cache.clear()`` runs, then its late response is released. It
shows:

1. A request that started before the clear cannot write its late response back (body or redirect
   index), although the caller still receives the response.
2. A request that starts after the clear caches normally, even for the same cache key.
3. Closing and reopening the database keeps the boundary, so a reopened process cannot gain
   write eligibility for an old request.
4. Two consecutive clears form two independent boundaries.
"""

import os
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from requests_cache import CachedSession, SQLiteCache


class PausingHandler(BaseHTTPRequestHandler):
    """Serves /late only after a shared event is released"""

    release = Event()
    started = Event()

    def do_GET(self):
        if self.path.startswith('/late'):
            self.started.set()
            self.release.wait(30)
        body = f'body for {self.path}'.encode()
        self.send_response(200)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def banner(title):
    print('\n' + '=' * 72)
    print(title)
    print('=' * 72)


def main():
    tmpdir = tempfile.mkdtemp(prefix='safe_clear_demo_')
    db_path = os.path.join(tmpdir, 'demo.sqlite')

    server = ThreadingHTTPServer(('127.0.0.1', 0), PausingHandler)
    Thread(target=server.serve_forever, daemon=True).start()
    base = f'http://127.0.0.1:{server.server_port}'

    backend = SQLiteCache(db_path, safe_clear=True)
    session = CachedSession(backend=backend)
    print(f'Cache database: {db_path}')
    print(f'Initial generation: {backend.acquire_generation()}')

    # --- 1. Old request in flight -> clear -> late response is discarded ---------------------
    banner('1. Late write from a pre-clear request is dropped')
    holder = {}

    def old_request():
        holder['response'] = session.get(f'{base}/late')

    thread = Thread(target=old_request)
    thread.start()
    PausingHandler.started.wait(5)
    print('Old request is waiting on the network (generation 0)')

    backend.clear()
    print(f'clear() committed; generation is now {backend.acquire_generation()}')

    PausingHandler.release.set()
    thread.join(5)
    print(f'Late response still returned to caller: {holder["response"].status_code}')
    print(f'Cached responses after late write attempt: {len(backend.responses)}')
    print(f'Cached redirects after late write attempt: {len(backend.redirects)}')
    assert len(backend.responses) == 0

    # --- 2. New request after the clear caches normally --------------------------------------
    banner('2. Post-clear request caches normally (same key allowed)')
    r1 = session.get(f'{base}/late?fresh=1')
    r2 = session.get(f'{base}/late?fresh=1')
    print(f'First request from cache? {r1.from_cache}')
    print(f'Second request from cache? {r2.from_cache}')
    assert r1.from_cache is False and r2.from_cache is True
    print(f'Cached responses: {len(backend.responses)} (generation {backend.acquire_generation()})')

    # --- 3. Reopen keeps the boundary ---------------------------------------------------------
    banner('3. Reopening the database preserves the barrier')
    backend.close()
    reopened = SQLiteCache(db_path, safe_clear=True)
    print(f'Generation after reopen: {reopened.acquire_generation()}')
    print(f'Generation 0 considered stale? {reopened.is_stale_generation(0)}')
    assert reopened.acquire_generation() == 1
    assert reopened.is_stale_generation(0)

    # --- 4. Two consecutive clears ------------------------------------------------------------
    banner('4. Consecutive clears are independent boundaries')
    reopened.clear()
    print(f'After one more clear: generation {reopened.acquire_generation()}')
    reopened.clear()
    print(f'After another clear:   generation {reopened.acquire_generation()}')
    assert reopened.acquire_generation() == 3
    reopened.close()

    banner('All assertions passed')
    server.shutdown()
    print(f'\nDatabase file left in place (logical delete, no file erase): {db_path}')


if __name__ == '__main__':
    main()
