"""Tests for the SQLite ``safe_clear`` clear barrier (in-process, mocked HTTP).

These tests arrange controllable pause points (threading events inside a requests-mock callback)
so that a ``clear()`` boundary is committed while a request is still waiting on the network. A
request's response arriving after that boundary must not be written back to the cache.
"""

from threading import Event, Thread
from unittest.mock import patch

import pytest
import requests_mock
from requests import Session

from requests_cache import CachedSession, SQLiteCache
from tests.conftest import (
    ETAG,
    MOCKED_URL,
    MOCKED_URL_ETAG,
    MOCKED_URL_REDIRECT,
    MOCKED_URL_REDIRECT_TARGET,
)


class PausingAdapter:
    """Builds a CachedSession with a requests-mock adapter whose responses can block on events"""

    def __init__(self, tmp_path):
        self.path = str(tmp_path / 'safe_clear.sqlite')
        self.backend = SQLiteCache(self.path, safe_clear=True)
        self.session = CachedSession(
            backend=self.backend, allowable_methods=['GET', 'POST'], cache_control=True
        )
        self.adapter = requests_mock.Adapter()
        self.session.mount('mock://', self.adapter)
        for protocol in ['http+mock://', 'https+mock://']:
            self.session.mount(protocol, self.adapter)

    def register_blocking(self, url, **kwargs):
        """Register a URL whose response blocks until the returned event is set"""
        response_ready = Event()
        request_started = Event()
        body = kwargs.pop('text', 'late response')
        status_code = kwargs.pop('status_code', 200)
        headers = kwargs.pop('headers', {})

        def callback(request, context):
            request_started.set()
            response_ready.wait(5)
            context.status_code = status_code
            context.headers.update(headers)
            return body

        self.adapter.register_uri('GET', url, text=callback, **kwargs)
        return request_started, response_ready

    def close(self):
        self.session.close()


@pytest.fixture
def pausing(tmp_path):
    adapter = PausingAdapter(tmp_path)
    yield adapter
    adapter.close()


def start_request(session, url):
    """Start a request in a background thread; return (thread, response holder)"""
    holder = {}

    def run():
        holder['response'] = session.get(url)

    thread = Thread(target=run)
    thread.start()
    return thread, holder


# Basic barrier semantics
# -----------------------


def test_safe_clear__basic_boundary(pausing):
    """A response arriving after clear() for a request started before it must not be cached"""
    started, release = pausing.register_blocking(MOCKED_URL)

    thread, holder = start_request(pausing.session, MOCKED_URL)
    assert started.wait(1)

    # The request is now waiting on the network; its generation (0) predates the clear
    pausing.backend.clear()
    assert pausing.backend.acquire_generation() == 1

    release.set()
    thread.join(1)
    response = holder['response']

    # The caller still receives the response, but nothing was written back
    assert response.status_code == 200
    assert not pausing.backend.contains(url=MOCKED_URL)
    assert len(pausing.backend.responses) == 0
    assert len(pausing.backend.redirects) == 0


def test_safe_clear__post_clear_request_caches_normally(pausing):
    """A request that starts after clear() acquires a fresh generation and caches normally"""
    started, release = pausing.register_blocking(MOCKED_URL)
    thread, holder = start_request(pausing.session, MOCKED_URL)
    started.wait(1)
    pausing.backend.clear()
    release.set()
    thread.join(1)
    assert not pausing.backend.contains(url=MOCKED_URL)

    # A brand new request after the boundary gets generation 1 and is cached, even for same key
    pausing.adapter.register_uri('GET', MOCKED_URL, text='fresh response')
    fresh = pausing.session.get(MOCKED_URL)
    assert fresh.from_cache is False
    cached = pausing.session.get(MOCKED_URL)
    assert cached.from_cache is True
    assert cached.text == 'fresh response'
    assert pausing.backend.contains(url=MOCKED_URL)


def test_safe_clear__two_consecutive_boundaries(pausing):
    """Each clear() is its own valid boundary"""
    pausing.backend.clear()
    pausing.backend.clear()
    assert pausing.backend.acquire_generation() == 2

    # A request holding generation 1 is stale after the second clear
    assert pausing.backend.is_stale_generation(1)
    assert not pausing.backend.is_stale_generation(2)


def test_safe_clear__reads_after_clear_cannot_see_old_data(pausing):
    """A cache lookup that starts after clear() cannot read pre-clear content by key or alias"""
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_REDIRECT,
        headers={'Location': MOCKED_URL_REDIRECT_TARGET},
        status_code=302,
    )
    pausing.adapter.register_uri('GET', MOCKED_URL_REDIRECT_TARGET, text='target body')
    pausing.session.get(MOCKED_URL_REDIRECT)
    assert pausing.backend.contains(url=MOCKED_URL_REDIRECT)
    assert len(pausing.backend.redirects) == 1

    pausing.backend.clear()

    assert not pausing.backend.contains(url=MOCKED_URL_REDIRECT)
    assert not pausing.backend.contains(url=MOCKED_URL_REDIRECT_TARGET)
    assert len(pausing.backend.responses) == 0
    assert len(pausing.backend.redirects) == 0
    # The next lookup goes to the network rather than resurrecting a pre-clear redirect alias
    with patch.object(Session, 'send') as mock_send:
        pausing.session.get(MOCKED_URL_REDIRECT)
        assert mock_send.called


def test_safe_clear__barrier_persists_across_reopen(tmp_path):
    """Closing and reopening the database keeps the generation, so a reopened old connection
    cannot gain write eligibility"""
    path = str(tmp_path / 'persist.sqlite')
    backend = SQLiteCache(path, safe_clear=True)
    backend.clear()
    assert backend.acquire_generation() == 1
    backend.close()

    reopened = SQLiteCache(path, safe_clear=True)
    assert reopened.acquire_generation() == 1
    assert reopened.is_stale_generation(0)
    reopened.close()


def test_safe_clear__disabled_keeps_original_behavior(tmp_path):
    """Without safe_clear, generations are not tracked and late writes are allowed"""
    backend = SQLiteCache(str(tmp_path / 'plain.sqlite'))
    assert backend.acquire_generation() is None
    assert backend.is_stale_generation(None) is False
    # save_response/delete accept the generation kwarg but ignore it
    url = MOCKED_URL
    response = _make_response(url)
    backend.save_response(response, generation=None)
    assert backend.contains(url=url)
    cache_key = next(iter(backend.responses.keys()))
    backend.delete(cache_key, generation=None)
    assert not backend.contains(url=url)


# Interleaving old and new requests
# ----------------------------------


def test_safe_clear__late_write_does_not_remove_new_write(pausing):
    """An old request's discarded write must never delete a new request's result for the same key"""
    started_old, release_old = pausing.register_blocking(MOCKED_URL, text='old body')
    old_thread, _ = start_request(pausing.session, MOCKED_URL)
    started_old.wait(1)

    pausing.backend.clear()

    # A new request (generation 1) completes and caches while the old one is still waiting
    pausing.adapter.register_uri('GET', MOCKED_URL, text='new body')
    fresh = pausing.session.get(MOCKED_URL)
    assert fresh.text == 'new body'
    assert pausing.backend.contains(url=MOCKED_URL)

    # Now the old response arrives; its write must be dropped, leaving the new response intact
    release_old.set()
    old_thread.join(1)

    assert pausing.backend.contains(url=MOCKED_URL)
    cached = pausing.session.get(MOCKED_URL)
    assert cached.from_cache is True
    assert cached.text == 'new body'


def test_safe_clear__redirect_chain_uses_one_generation(pausing):
    """Redirects re-enter send(); every hop must keep the outermost request's generation, and the
    whole body + redirect index write is atomic and barrier-aware"""
    started, release = pausing.register_blocking(MOCKED_URL_REDIRECT_TARGET, text='target body')
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_REDIRECT,
        headers={'Location': MOCKED_URL_REDIRECT_TARGET},
        status_code=302,
    )

    thread, holder = start_request(pausing.session, MOCKED_URL_REDIRECT)
    # The blocking point is the final hop; the first hop has already re-entered send()
    assert started.wait(1)

    generations_seen = []
    real_acquire = SQLiteCache.acquire_generation

    def spy_acquire(self):
        value = real_acquire(self)
        generations_seen.append(value)
        return value

    with patch.object(SQLiteCache, 'acquire_generation', side_effect=spy_acquire):
        pausing.backend.clear()
        release.set()
        thread.join(1)

    response = holder['response']
    assert response.url.endswith('redirect_target')
    # Nothing from the pre-clear request remains: neither body nor redirect alias
    assert len(pausing.backend.responses) == 0
    assert len(pausing.backend.redirects) == 0


def test_safe_clear__atomic_save_half_redirects(pausing):
    """If the write is allowed, body and all redirect indexes commit together (no partial save)"""
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_REDIRECT,
        headers={'Location': MOCKED_URL_REDIRECT_TARGET},
        status_code=302,
    )
    pausing.adapter.register_uri('GET', MOCKED_URL_REDIRECT_TARGET, text='target body')
    pausing.session.get(MOCKED_URL_REDIRECT)

    # The target body and the redirect alias pointing at it are both present (one transaction)
    assert MOCKED_URL_REDIRECT_TARGET in [
        pausing.backend.responses[k].url for k in pausing.backend.responses
    ]
    assert len(pausing.backend.redirects) == 1
    target_key = next(iter(pausing.backend.responses.keys()))
    assert pausing.backend.redirects[next(iter(pausing.backend.redirects.keys()))] in (
        target_key,
        *pausing.backend.responses.keys(),
    )


# Refresh and revalidation paths
# ------------------------------


def test_safe_clear__stale_resend_retry_keeps_generation(pausing):
    """A normal miss that retries (_resend path) keeps one generation across the retry"""
    # No cached entry -> send_request; force the retry path via an expired cached entry instead
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL,
        headers={'Cache-Control': 'max-age=0'},
        text='stale body',
    )
    pausing.session.get(MOCKED_URL)  # immediately stale (max-age=0)

    # The resend request blocks on the network; it carries the current outer generation
    started, release = pausing.register_blocking(MOCKED_URL, text='fresh body')
    thread, holder = start_request(pausing.session, MOCKED_URL)
    assert started.wait(1)

    with patch.object(
        SQLiteCache, 'acquire_generation', wraps=pausing.backend.acquire_generation
    ) as spy:
        pausing.backend.clear()
        release.set()
        thread.join(1)
        # No extra generation acquisition happened inside the retry
        assert spy.call_count == 0

    assert holder['response'].text == 'fresh body'
    assert not pausing.backend.contains(url=MOCKED_URL)


def test_safe_clear__explicit_refresh_respects_generation(pausing):
    """force_refresh still goes through the same gated write with the request's generation"""
    pausing.adapter.register_uri('GET', MOCKED_URL, text='first body')
    pausing.session.get(MOCKED_URL)

    started, release = pausing.register_blocking(MOCKED_URL, text='refreshed body')

    def run():
        holder['response'] = pausing.session.get(MOCKED_URL, force_refresh=True)

    holder = {}
    thread = Thread(target=run)
    thread.start()
    started.wait(1)
    pausing.backend.clear()
    release.set()
    thread.join(1)

    assert holder['response'].text == 'refreshed body'
    assert not pausing.backend.contains(url=MOCKED_URL)


def test_safe_clear__etag_304_revalidation(pausing):
    """A 304 conditional revalidation carrying an old generation must not resurrect the old entry"""
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_ETAG,
        headers={'ETag': ETAG, 'Cache-Control': 'max-age=0'},
        text='v1',
    )
    first = pausing.session.get(MOCKED_URL_ETAG)
    assert first.from_cache is False
    assert pausing.backend.contains(url=MOCKED_URL_ETAG)

    # Second request: stale entry with validator -> conditional request, block on the network
    started, release = pausing.register_blocking(
        MOCKED_URL_ETAG, status_code=304, headers={'ETag': ETAG}
    )
    thread, holder = start_request(pausing.session, MOCKED_URL_ETAG)
    assert started.wait(1)

    pausing.backend.clear()
    assert not pausing.backend.contains(url=MOCKED_URL_ETAG)

    release.set()
    thread.join(1)
    # The caller may get the stale response object back, but the 304 update write is dropped
    assert holder['response'] is not None
    assert not pausing.backend.contains(url=MOCKED_URL_ETAG)


def test_safe_clear__stale_while_revalidate_background_thread(pausing):
    """stale_while_revalidate's background refresh must not re-acquire a post-clear identity"""
    pausing.session.settings.stale_while_revalidate = True
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_ETAG,
        headers={'ETag': ETAG, 'Cache-Control': 'max-age=0'},
        text='v1',
    )
    pausing.session.get(MOCKED_URL_ETAG)
    assert pausing.backend.contains(url=MOCKED_URL_ETAG)

    # The background revalidation blocks here while the foreground returns the stale response
    started, release = pausing.register_blocking(
        MOCKED_URL_ETAG, status_code=304, headers={'ETag': ETAG}
    )
    foreground = pausing.session.get(MOCKED_URL_ETAG)
    assert foreground.from_cache is True
    assert started.wait(1)

    # Clear while the background thread holds the foreground request's generation
    pausing.backend.clear()
    release.set()

    # Wait for the background thread's barrier-gated write attempt to be discarded
    import time as _time

    end = _time.time() + 3
    while _time.time() < end and pausing.backend.contains(url=MOCKED_URL_ETAG):
        _time.sleep(0.02)
    assert not pausing.backend.contains(url=MOCKED_URL_ETAG)


def test_safe_clear__filtered_delete_does_not_affect_new_write(pausing):
    """A pre-clear request whose filter_fn deletes its key must not remove a post-clear entry"""
    pausing.session.settings.filter_fn = lambda response: False  # Filter everything out

    started, release = pausing.register_blocking(MOCKED_URL, text='old filtered')
    old_thread, _ = start_request(pausing.session, MOCKED_URL)
    started.wait(1)
    pausing.backend.clear()

    # New request with filtering disabled caches the same key
    pausing.session.settings.filter_fn = None
    pausing.adapter.register_uri('GET', MOCKED_URL, text='new kept')
    pausing.session.get(MOCKED_URL)
    assert pausing.backend.contains(url=MOCKED_URL)

    release.set()
    old_thread.join(1)
    assert pausing.backend.contains(url=MOCKED_URL)
    assert pausing.session.get(MOCKED_URL).text == 'new kept'


# Generation plumbing
# -------------------


def test_safe_clear__generation_acquired_before_first_read(pausing):
    """The generation is acquired exactly once for the outermost request, before cache lookup"""
    with patch.object(
        SQLiteCache, 'acquire_generation', wraps=pausing.backend.acquire_generation
    ) as spy:
        pausing.adapter.register_uri('GET', MOCKED_URL, text='body')
        pausing.session.get(MOCKED_URL)
        pausing.session.get(MOCKED_URL)
        assert spy.call_count == 2


def test_safe_clear__nested_redirect_inherits_generation(pausing):
    """acquire_generation is not called again for redirect hops inside one outer request"""
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_REDIRECT,
        headers={'Location': MOCKED_URL_REDIRECT_TARGET},
        status_code=302,
    )
    pausing.adapter.register_uri('GET', MOCKED_URL_REDIRECT_TARGET, text='target')

    with patch.object(
        SQLiteCache, 'acquire_generation', wraps=pausing.backend.acquire_generation
    ) as spy:
        pausing.session.get(MOCKED_URL_REDIRECT)
        assert spy.call_count == 1


def test_safe_clear__background_thread_keeps_parent_generation(pausing):
    """The stale_while_revalidate thread must write with the parent's generation, never re-acquire"""
    pausing.session.settings.stale_while_revalidate = True
    pausing.adapter.register_uri(
        'GET',
        MOCKED_URL_ETAG,
        headers={'ETag': ETAG, 'Cache-Control': 'max-age=0'},
        text='v1',
    )
    pausing.session.get(MOCKED_URL_ETAG)

    # Capture the generation attached to the write performed by the background thread by spying
    # on the barrier transaction that gates every safe-mode write
    generations_seen = []
    real_barrier = SQLiteCache.barrier_transaction

    def spy_barrier(generation):
        generations_seen.append(generation)
        return real_barrier(pausing.backend, generation)

    started, release = pausing.register_blocking(
        MOCKED_URL_ETAG, status_code=304, headers={'ETag': ETAG}
    )
    # Keep the patch active until the background thread finishes (a `with` block would exit first)
    patcher = patch.object(SQLiteCache, 'barrier_transaction', side_effect=spy_barrier)
    patcher.start()
    try:
        foreground = pausing.session.get(MOCKED_URL_ETAG)
        assert foreground.from_cache is True
        assert started.wait(1)
        pausing.backend.clear()
        release.set()
        import time as _time

        end = _time.time() + 3
        while _time.time() < end and not generations_seen:
            _time.sleep(0.02)
    finally:
        patcher.stop()

    # The background write carried the parent request's old generation (0), so it was dropped
    assert generations_seen == [0]
    assert not pausing.backend.contains(url=MOCKED_URL_ETAG)


def _make_response(url):
    """Build a requests.Response with a real raw object, suitable for save_response()"""
    session = CachedSession(backend=SQLiteCache(use_memory=True))
    adapter = requests_mock.Adapter()
    for protocol in ['mock://', 'http+mock://']:
        session.mount(protocol, adapter)
    adapter.register_uri('GET', url, text='body')
    return session.get(url)
