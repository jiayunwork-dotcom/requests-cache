"""Terminal demo for the SQLite multi-version (``Vary``) cache mode.

Run with the project virtualenv, e.g.::

    .venv/bin/python examples/multi_version_demo.py

The demo serves one URL from a small local HTTP server whose response depends on the request's
``Accept`` header, and demonstrates:

1. Two ``Vary: Accept`` versions coexisting: alternating requests each come from the cache.
2. The origin switching to ``Vary: Accept-Language``: the old group is invalidated, and the new
   set takes effect together with its first version.
3. A late 304 that changes the ``Vary`` set arriving after the selected version was replaced: the
   stale merge is refused, and the request is retried without conditional headers.

The demo uses only the standard library + requests-cache.
"""

import os
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from requests_cache import CachedSession, SQLiteCache

STATE = {'vary': 'Accept', 'etag': '"v1"', 'language': 'en'}


class VaryHandler(BaseHTTPRequestHandler):
    """Serves /report, varying its body by Accept, then by Accept-Language"""

    def do_GET(self):
        accept = self.headers.get('Accept', '<missing>')
        vary = STATE['vary']
        if self.headers.get('If-None-Match') == STATE['etag']:
            self.send_response(304)
            self.send_header('Vary', 'Accept-Language')
            self.end_headers()
            return
        if vary == 'Accept-Language':
            body = f'report (lang={self.headers.get("Accept-Language", "<missing>")})'.encode()
        else:
            body = f'report for Accept={accept}'.encode()
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain')
        self.send_header('Vary', vary)
        self.send_header('ETag', STATE['etag'])
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class PausingHandler(VaryHandler):
    """Like VaryHandler, but a conditional request for the initial ETag blocks until released"""

    started = Event()
    release = Event()

    def do_GET(self):
        if self.headers.get('If-None-Match') == '"v1"':
            PausingHandler.started.set()
            PausingHandler.release.wait(10)
            self.send_response(304)
            self.send_header('Vary', 'Accept-Language')
            self.end_headers()
            return
        super().do_GET()


def banner(title):
    print('\n' + '=' * 72)
    print(title)
    print('=' * 72)


def main():
    tmpdir = tempfile.mkdtemp(prefix='multi_version_demo_')
    db_path = os.path.join(tmpdir, 'demo.sqlite')
    server = ThreadingHTTPServer(('127.0.0.1', 0), PausingHandler)
    Thread(target=server.serve_forever, daemon=True).start()
    url = f'http://127.0.0.1:{server.server_port}/report'

    backend = SQLiteCache(db_path, multi_version=True, safe_clear=True)
    session = CachedSession(backend=backend, expire_after=-1)
    print(f'Cache database: {db_path}')

    json_headers = {'Accept': 'application/json'}
    text_headers = {'Accept': 'text/plain'}

    # --- 1. Two versions coexist ---------------------------------------------------------------
    banner('1. Two Vary: Accept versions coexist and alternate cache hits')
    for label, headers in [
        ('json (1st, network)', json_headers),
        ('text (1st, network)', text_headers),
        ('json (2nd)', json_headers),
        ('text (2nd)', text_headers),
        ('json (3rd)', json_headers),
        ('text (3rd)', text_headers),
    ]:
        response = session.get(url, headers=headers)
        print(f'  {label:<20} from_cache={response.from_cache!s:<5} body={response.text!r}')
        assert response.from_cache is ('1st' not in label)

    # --- 2. The origin changes its Vary set ----------------------------------------------------
    banner('2. Origin switches to Vary: Accept-Language; the old group is invalidated')
    STATE['vary'] = 'Accept-Language'
    lang_en = {'Accept': 'application/json', 'Accept-Language': 'en'}
    lang_fr = {'Accept': 'application/json', 'Accept-Language': 'fr'}
    r1 = session.get(url, headers=lang_en, force_refresh=True)
    print(f'  fresh en            from_cache={r1.from_cache!s:<5} body={r1.text!r}')
    r2 = session.get(url, headers=lang_fr)
    print(f'  fresh fr (network)  from_cache={r2.from_cache!s:<5} body={r2.text!r}')
    r3 = session.get(url, headers=lang_en)
    print(f'  en from cache       from_cache={r3.from_cache!s:<5} body={r3.text!r}')
    old = session.get(url, headers={'Accept': 'application/vnd.other', 'Accept-Language': 'en'})
    print(f'  old Accept variant  from_cache={old.from_cache!s:<5} body={old.text!r}')
    assert old.text == r3.text  # Accept is ignored under the new set

    # --- 3. Late 304 after the selected revision was replaced ----------------------------------
    banner('3. Late 304 whose selected revision was replaced: merge refused, then retried')
    # Back to Vary: Accept; cache the v1 version, which is the selected revision for this request
    STATE['vary'] = 'Accept'
    STATE['etag'] = '"v1"'
    session.get(url, headers=json_headers, force_refresh=True)
    selected = session.cache.get_response(
        backend.create_key(session.prepare_request(__import__('requests').Request('GET', url))),
        request_headers=json_headers,
    )
    print(f'  selected revision:  {selected.vary_revision} (etag {STATE["etag"]})')

    # Start a conditional revalidation; the server holds its 304
    holder = {}

    def revalidate():
        holder['response'] = session.get(url, headers=json_headers, refresh=True)

    thread = Thread(target=revalidate)
    thread.start()
    assert PausingHandler.started.wait(5)
    print('  conditional request is waiting on the network...')

    # While it waits, the same version is replaced by a newer 200 (new ETag) without conditional
    # headers (no If-None-Match), so the server answers immediately
    STATE['etag'] = '"v2"'
    STATE['vary'] = 'Accept'
    replaced = session.get(url, headers=json_headers, force_refresh=True)
    print(f'  replacement body:   {replaced.text!r} (etag {STATE["etag"]})')

    # Now release the late 304. Its selected revision is no longer current, so the merge is
    # refused and the request is retried without conditional headers.
    PausingHandler.release.set()
    thread.join(10)
    response = holder['response']
    print(f'  late-304 result:    status={response.status_code} from_cache={response.from_cache}')
    print(f'                      body={response.text!r}')

    session.close()
    banner('All assertions passed')
    server.shutdown()


if __name__ == '__main__':
    main()
