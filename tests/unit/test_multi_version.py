"""Tests for the SQLite multi-version (Vary) cache mode.

Two responses for the same request key can coexist when the origin's ``Vary`` header qualifies
them by different request headers. When the origin changes its ``Vary`` set, all versions from the
old set are invalidated together with the switch.
"""

from datetime import timedelta
from threading import Event, Thread

import pytest
import requests
import requests_mock

from requests_cache import CachedSession, SQLiteCache
from requests_cache.backends.vary import parse_vary, variant_key, vary_set_key
from requests_cache.policy import utcnow
from tests.conftest import (
    ETAG,
    MOCKED_URL_VARY,
    MOCKED_URL_VARY_REDIRECT,
    MOCKED_URL_VARY_REDIRECT_TARGET,
)


def get_key(session, url=MOCKED_URL_VARY, params=None):
    request = requests.Request('GET', url, params=params).prepare()
    return session.cache.create_key(request)


# Vary parsing and variant keys
# ------------------------------


@pytest.mark.parametrize(
    'value, expected_names, expected_any',
    [
        (None, (), False),
        ('', (), False),
        ('Accept', ('accept',), False),
        ('ACCEPT', ('accept',), False),
        ('Accept-Language, Accept', ('accept', 'accept-language'), False),
        ('accept, Accept', ('accept',), False),
        ('  Accept ,  Accept-Encoding  ', ('accept', 'accept-encoding'), False),
        ('*', (), True),
        ('*, Accept', (), True),
        (' * ', (), True),
    ],
)
def test_parse_vary(value, expected_names, expected_any):
    names, is_any = parse_vary(value)
    assert names == expected_names
    assert is_any is expected_any


def test_variant_key__normalization():
    set_key = vary_set_key(['Accept', 'accept-language'])
    # Field names ignore case, order, and duplicates; values are compared verbatim
    a = variant_key(set_key, {'Accept': 'text/plain', 'Accept-Language': 'en'})
    b = variant_key(set_key, {'accept-language': 'en', 'ACCEPT': 'text/plain'})
    assert a == b
    # Different values differ
    assert a != variant_key(set_key, {'Accept': 'text/html', 'Accept-Language': 'en'})
    # Missing and empty values are different
    missing = variant_key(set_key, {'Accept-Language': 'en'})
    empty = variant_key(set_key, {'Accept': '', 'Accept-Language': 'en'})
    assert missing != empty


# Coexistence of versions
# ------------------------


def test_versions_coexist(vary_adapter, multi_version_session):
    """Alternating between two versions must keep both, and both must stay cache hits"""
    session = multi_version_session
    h1 = {'Accept': 'application/json'}
    h2 = {'Accept': 'text/plain'}

    r1 = session.get(MOCKED_URL_VARY, headers=h1)
    r2 = session.get(MOCKED_URL_VARY, headers=h2)
    assert r1.from_cache is False and r2.from_cache is False

    for _ in range(3):
        assert session.get(MOCKED_URL_VARY, headers=h1).from_cache is True
        assert session.get(MOCKED_URL_VARY, headers=h2).from_cache is True

    assert session.get(MOCKED_URL_VARY, headers=h1).text == 'body: application/json'
    assert session.get(MOCKED_URL_VARY, headers=h2).text == 'body: text/plain'


def test_versions_coexist__missing_vs_empty(vary_adapter, multi_version_session):
    session = multi_version_session
    # Missing Accept and explicitly empty Accept are different versions
    missing = session.get(MOCKED_URL_VARY)
    empty = session.get(MOCKED_URL_VARY, headers={'Accept': ''})
    assert missing.from_cache is False and empty.from_cache is False
    assert session.get(MOCKED_URL_VARY).from_cache is True
    assert session.get(MOCKED_URL_VARY, headers={'Accept': ''}).from_cache is True
    assert (
        session.get(MOCKED_URL_VARY).text
        != session.get(MOCKED_URL_VARY, headers={'Accept': ''}).text
    )


def test_same_version_last_200_wins(vary_adapter, multi_version_session):
    """For the same version, the later committed 200 replaces the earlier one"""
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['body'] = 'first'
    assert session.get(MOCKED_URL_VARY, headers=h).text == 'first'

    vary_adapter['body'] = 'second'
    r = session.get(MOCKED_URL_VARY, headers=h, force_refresh=True)
    assert r.text == 'second'

    assert session.get(MOCKED_URL_VARY, headers=h).text == 'second'


def test_no_vary_is_empty_set(vary_adapter, multi_version_session):
    """Without a Vary header, the empty version is used"""
    session = multi_version_session
    vary_adapter['vary'] = None
    session.get(MOCKED_URL_VARY, headers={'Accept': 'a'})
    # A different Accept header still matches the unvaried version
    assert session.get(MOCKED_URL_VARY, headers={'Accept': 'b'}).from_cache is True


def test_vary_set_change_invalidates_old_versions(vary_adapter, multi_version_session):
    session = multi_version_session
    h1 = {'Accept': 'application/json'}
    h2 = {'Accept': 'text/plain'}
    session.get(MOCKED_URL_VARY, headers=h1)
    session.get(MOCKED_URL_VARY, headers=h2)

    # The origin now varies on Accept-Language instead: the old group is invalidated
    vary_adapter['vary'] = 'Accept-Language'
    vary_adapter['body'] = 'new-set'
    h3 = {'Accept': 'application/json', 'Accept-Language': 'en'}
    r = session.get(MOCKED_URL_VARY, headers=h3, force_refresh=True)
    assert r.from_cache is False
    assert r.text == 'new-set'

    # Both old Accept versions are gone: their bodies are never returned again. Under the new
    # set, Accept is ignored and only Accept-Language distinguishes versions, so both old headers
    # resolve to the same new version.
    new_body = r.text
    assert session.get(MOCKED_URL_VARY, headers=h1).text == new_body
    assert session.get(MOCKED_URL_VARY, headers=h2).text == new_body
    # The new version is cached
    assert session.get(MOCKED_URL_VARY, headers=h3).from_cache is True


def test_vary_star_invalidates_and_stores_nothing(vary_adapter, multi_version_session):
    session = multi_version_session
    session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'})
    assert session.cache.contains(url=MOCKED_URL_VARY)

    vary_adapter['vary'] = '*'
    vary_adapter['body'] = 'uncacheable'
    r = session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'}, force_refresh=True)
    assert r.from_cache is False
    assert r.text == 'uncacheable'

    # Old group invalidated, and this body was not stored
    assert not session.cache.contains(url=MOCKED_URL_VARY)
    assert len(session.cache.responses) == 0
    assert session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'}).from_cache is False


def test_vary_set_same_keeps_versions(vary_adapter, multi_version_session):
    """Reordering/duplicating/capitalizing the same field names is the same Vary set"""
    session = multi_version_session
    vary_adapter['vary'] = 'Accept, Accept-Language'
    h1 = {'Accept': 'a', 'Accept-Language': 'en'}
    h2 = {'Accept': 'b', 'Accept-Language': 'en'}
    session.get(MOCKED_URL_VARY, headers=h1)

    vary_adapter['vary'] = 'accept-language , ACCEPT'
    vary_adapter['body'] = 'changed-body'
    assert session.get(MOCKED_URL_VARY, headers=h2, force_refresh=True).text == 'changed-body'

    # h1 survives the set-unchanged write, and both are cached
    assert session.get(MOCKED_URL_VARY, headers=h1).from_cache is True
    assert session.get(MOCKED_URL_VARY, headers=h2).from_cache is True


# Read-only cache misses use the library's miss response
# ------------------------------------------------------


def test_only_if_cached__no_matching_version(vary_adapter, multi_version_session):
    session = multi_version_session
    session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'})
    r = session.get(MOCKED_URL_VARY, headers={'Accept': 'text/plain'}, only_if_cached=True)
    assert r.status_code == 504
    assert r.reason == 'Not Cached'


# Revalidation of a matching version
# -----------------------------------


def test_revalidate_matching_version(vary_adapter, multi_version_session):
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['etag'] = ETAG
    vary_adapter['body'] = 'original'
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)

    vary_adapter['conditional_304'] = True
    r = session.get(MOCKED_URL_VARY, headers=h, refresh=True)
    assert r.from_cache is True and r.revalidated is True
    assert r.text == 'original'


def test_vary_mismatch_does_not_revalidate_other_version(vary_adapter, multi_version_session):
    """A different version must not carry the cached version's validators"""
    session = multi_version_session
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'}, expire_after=-1)

    vary_adapter['conditional_304'] = True
    r = session.get(MOCKED_URL_VARY, headers={'Accept': 'text/plain'})
    # The request must have gone to the network as a plain miss, not a conditional request
    assert r.from_cache is False


def test_304_changed_vary_set__invalidate_and_refetch(vary_adapter, multi_version_session):
    """A 304 that changes the Vary set invalidates the old group when the selected revision is
    still valid, then the request is retried without conditional headers."""
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['etag'] = ETAG
    vary_adapter['body'] = 'v1'
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)

    # The 304 changes the Vary set to Accept-Language
    vary_adapter['conditional_304'] = True
    vary_adapter['vary_304'] = 'Accept-Language'
    vary_adapter['vary'] = 'Accept-Language'
    vary_adapter['body'] = 'v2'
    r = session.get(MOCKED_URL_VARY, headers=h, refresh=True)

    # The retried (unconditional) 200 is used, and the new set is in effect
    assert r.from_cache is False
    assert r.text == 'v2'
    group = session.cache.get_vary_group(get_key(session))
    assert group == vary_set_key(['accept-language'])
    assert session.get(MOCKED_URL_VARY, headers=h).from_cache is True
    # The 304's new set is now in effect, so a stale Accept-based version can no longer match


def test_304_vary_star__invalidate_and_refetch(vary_adapter, multi_version_session):
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)

    vary_adapter['conditional_304'] = True
    vary_adapter['vary_304'] = '*'
    vary_adapter['vary'] = None
    vary_adapter['body'] = 'uncacheable'
    r = session.get(MOCKED_URL_VARY, headers=h, refresh=True)
    assert r.from_cache is False
    assert r.text == 'uncacheable'
    # The old group is invalidated. The retried 200 is processed normally: since it has no Vary
    # header here, it starts a fresh unvaried group with the retried body.
    assert session.cache.get_vary_group(get_key(session)) == vary_set_key([])
    assert len(session.cache.responses) == 1
    assert session.get(MOCKED_URL_VARY, headers=h).text == 'uncacheable'


def test_304_with_same_vary_set_merges(vary_adapter, multi_version_session):
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)

    vary_adapter['conditional_304'] = True
    r = session.get(MOCKED_URL_VARY, headers=h, refresh=True)
    assert r.from_cache is True and r.revalidated is True


def test_304_after_selected_revision_replaced__refetch(vary_adapter, multi_version_session):
    """If the selected record is replaced while the 304 is in flight, resend unconditionally"""
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['etag'] = ETAG
    vary_adapter['body'] = 'v1'
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)

    selected = session.cache.get_response(get_key(session), request_headers=h)
    revision = selected.vary_revision

    # Simulate a concurrent write replacing the same version
    vary_adapter['body'] = 'v2'
    selected_new = session.get(MOCKED_URL_VARY, headers=h, force_refresh=True)
    assert selected_new.text == 'v2'
    assert selected.vary_revision == revision

    # The replacement bumps the revision, so a merge with the old revision is rejected
    accepted = session.cache.merge_vary_response(selected, get_key(session), None, generation=None)
    assert accepted is False


def test_304_selected_revision_deleted__refetch(vary_adapter, multi_version_session):
    session = multi_version_session
    h = {'Accept': 'application/json'}
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)
    selected = session.cache.get_response(get_key(session), request_headers=h)
    session.cache.delete(get_key(session))

    assert not session.cache.check_vary_revision(
        get_key(session), selected.vary_set, selected.vary_revision, selected.vary_variant_key
    )


# Redirects
# ---------


def test_redirect_chain_not_cached(multi_version_session):
    session = multi_version_session
    adapter = session.mock_adapter
    adapter.register_uri(
        'GET',
        MOCKED_URL_VARY_REDIRECT,
        headers={'Location': MOCKED_URL_VARY_REDIRECT_TARGET},
        status_code=302,
    )
    adapter.register_uri(
        'GET',
        MOCKED_URL_VARY_REDIRECT_TARGET,
        headers={'Vary': 'Accept'},
        text='target',
    )
    r = session.get(MOCKED_URL_VARY_REDIRECT)
    assert r.url == MOCKED_URL_VARY_REDIRECT_TARGET
    assert r.from_cache is False

    # Neither hop is stored and no alias exists
    assert len(session.cache.responses) == 0
    assert len(session.cache.redirects) == 0
    assert not session.cache.contains(url=MOCKED_URL_VARY_REDIRECT_TARGET)
    # The following request goes to the network again
    assert session.get(MOCKED_URL_VARY_REDIRECT_TARGET).from_cache is False


def test_redirect_hop_bypasses_cache(multi_version_session):
    """After a redirect, later hops must bypass an existing cache entry"""
    session = multi_version_session
    adapter = session.mock_adapter
    adapter.register_uri(
        'GET', MOCKED_URL_VARY_REDIRECT_TARGET, headers={'Vary': 'Accept'}, text='direct'
    )
    # Populate the target cache
    session.get(MOCKED_URL_VARY_REDIRECT_TARGET)
    assert session.get(MOCKED_URL_VARY_REDIRECT_TARGET).from_cache is True

    adapter.register_uri(
        'GET',
        MOCKED_URL_VARY_REDIRECT,
        headers={'Location': MOCKED_URL_VARY_REDIRECT_TARGET},
        status_code=302,
    )
    r = session.get(MOCKED_URL_VARY_REDIRECT)
    assert r.from_cache is False


# Force refresh and clear use the same versions
# ----------------------------------------------


def test_force_refresh_preserves_other_versions(vary_adapter, multi_version_session):
    session = multi_version_session
    h1 = {'Accept': 'a'}
    h2 = {'Accept': 'b'}
    session.get(MOCKED_URL_VARY, headers=h1)
    session.get(MOCKED_URL_VARY, headers=h2)

    vary_adapter['body'] = 'refreshed'
    session.get(MOCKED_URL_VARY, headers=h1, force_refresh=True)
    assert session.get(MOCKED_URL_VARY, headers=h1).text == 'refreshed'
    # The other version is untouched
    assert session.get(MOCKED_URL_VARY, headers=h2).from_cache is True


def test_clear_clears_versions(vary_adapter, multi_version_session):
    session = multi_version_session
    session.get(MOCKED_URL_VARY, headers={'Accept': 'a'})
    session.get(MOCKED_URL_VARY, headers={'Accept': 'b'})
    session.cache.clear()
    assert len(session.cache.responses) == 0
    assert session.cache.get_vary_group(get_key(session)) is None
    assert not session.cache.contains(url=MOCKED_URL_VARY)


def test_delete_group_removes_all_versions(vary_adapter, multi_version_session):
    session = multi_version_session
    session.get(MOCKED_URL_VARY, headers={'Accept': 'a'})
    session.get(MOCKED_URL_VARY, headers={'Accept': 'b'})
    session.cache.delete(get_key(session))
    assert len(session.cache.responses) == 0
    assert session.cache.get_vary_group(get_key(session)) is None


# Persistence and shared database
# --------------------------------


def test_versions_persist_across_reopen(tmp_path):
    db_path = str(tmp_path / 'mv.sqlite')
    backend = SQLiteCache(db_path, multi_version=True)
    session = CachedSession(backend=backend)
    adapter = requests_mock.Adapter()
    session.mount('mock://', adapter)

    def callback(request, context):
        context.headers['Vary'] = 'Accept'
        return request.headers.get('Accept')

    adapter.register_uri('GET', 'mock://x/v', text=callback)
    session.get('mock://x/v', headers={'Accept': 'a'})
    session.get('mock://x/v', headers={'Accept': 'b'})
    session.close()

    reopened = CachedSession(backend=SQLiteCache(db_path, multi_version=True))
    reopened.mount('mock://', adapter)
    # Both versions survive the reopen
    assert reopened.get('mock://x/v', headers={'Accept': 'a'}).text == 'a'
    assert reopened.get('mock://x/v', headers={'Accept': 'b'}).text == 'b'
    assert reopened.get('mock://x/v', headers={'Accept': 'a'}).from_cache is True
    reopened.close()


def test_last_committed_group_after_reopen(tmp_path):
    """The recorded Vary set is persisted, so a reopened session reads with the final group"""
    db_path = str(tmp_path / 'mv.sqlite')
    state = {'vary': 'Accept'}
    adapter = requests_mock.Adapter()

    def callback(request, context):
        context.headers['Vary'] = state['vary']
        return request.headers.get('Accept', '')

    adapter.register_uri('GET', 'mock://x/v', text=callback)

    session = CachedSession(backend=SQLiteCache(db_path, multi_version=True))
    session.mount('mock://', adapter)
    session.get('mock://x/v', headers={'Accept': 'a'})
    session.get('mock://x/v', headers={'Accept': 'b'})
    state['vary'] = 'Accept-Language'
    # force_refresh is needed to observe the origin-side change; otherwise the old set is a hit
    session.get('mock://x/v', headers={'Accept': 'a', 'Accept-Language': 'en'}, force_refresh=True)
    session.close()

    reopened = CachedSession(backend=SQLiteCache(db_path, multi_version=True))
    reopened.mount('mock://', adapter)
    # Under the new set, both old Accept versions no longer match
    assert reopened.get('mock://x/v', headers={'Accept': 'a'}).from_cache is False
    assert reopened.get('mock://x/v', headers={'Accept': 'a', 'Accept-Language': 'en'}).from_cache
    reopened.close()


def test_shared_database_processes_commit_order(tmp_path):
    """Two independent connections: the later committed group is the one that is read"""
    db_path = str(tmp_path / 'mv.sqlite')
    backend_a = SQLiteCache(db_path, multi_version=True)
    backend_b = SQLiteCache(db_path, multi_version=True)

    def make_response(accept, vary='Accept', body='body'):
        session = CachedSession(backend=backend_a)
        adapter = requests_mock.Adapter()

        def callback(request, context):
            context.headers['Vary'] = vary
            return body

        adapter.register_uri('GET', 'mock://x/v', text=callback)
        session.mount('mock://', adapter)
        response = session.get('mock://x/v', headers={'Accept': accept})
        session.close()
        return response

    # Connection A stores two versions under Vary: Accept
    make_response('a')
    make_response('b')
    key = backend_a.create_key(requests.Request('GET', 'mock://x/v'))
    assert backend_a.get_vary_group(key) == vary_set_key(['accept'])

    # Connection B commits a new Vary set; both connections see the new group afterwards
    session_b = CachedSession(backend=backend_b)
    adapter = requests_mock.Adapter()
    adapter.register_uri('GET', 'mock://x/v', headers={'Vary': 'Accept-Language'}, text='new')
    session_b.mount('mock://', adapter)
    session_b.get(
        'mock://x/v', headers={'Accept': 'a', 'Accept-Language': 'en'}, force_refresh=True
    )
    session_b.close()

    assert backend_a.get_vary_group(key) == vary_set_key(['accept-language'])
    # Connection A, reading after B's commit, uses B's group
    assert backend_a.get_vary_response(key, {'Accept': 'a', 'Accept-Language': 'en'}) is not None
    assert backend_a.get_vary_response(key, {'Accept': 'a'}) is None
    backend_a.close()
    backend_b.close()


# Clear barrier
# --------------


def test_safe_clear__late_write_dropped(tmp_path):
    """A late response started before clear() must not be committed afterwards"""
    db_path = str(tmp_path / 'mv.sqlite')
    backend = SQLiteCache(db_path, multi_version=True, safe_clear=True)
    session = CachedSession(backend=backend)
    adapter = requests_mock.Adapter()
    session.mount('mock://', adapter)

    started = Event()
    release = Event()

    def callback(request, context):
        context.headers['Vary'] = 'Accept'
        started.set()
        release.wait(5)
        return 'late'

    adapter.register_uri('GET', 'mock://x/v', text=callback)
    holder = {}

    def run():
        holder['response'] = session.get('mock://x/v', headers={'Accept': 'a'})

    thread = Thread(target=run)
    thread.start()
    assert started.wait(1)

    backend.clear()
    release.set()
    thread.join(2)

    assert holder['response'].text == 'late'
    assert len(backend.responses) == 0
    key = backend.create_key(requests.Request('GET', 'mock://x/v'))
    assert backend.get_vary_group(key) is None


def test_safe_clear__post_clear_caches_normally(tmp_path):
    db_path = str(tmp_path / 'mv.sqlite')
    backend = SQLiteCache(db_path, multi_version=True, safe_clear=True)
    session = CachedSession(backend=backend)
    adapter = requests_mock.Adapter()
    session.mount('mock://', adapter)
    adapter.register_uri('GET', 'mock://x/v', headers={'Vary': 'Accept'}, text='body')

    backend.clear()
    session.get('mock://x/v', headers={'Accept': 'a'})
    assert session.get('mock://x/v', headers={'Accept': 'a'}).from_cache is True


# Disabled sessions keep original behavior
# ----------------------------------------


def test_disabled_mode_keeps_original_behavior(mock_session):
    cookie_headers = {'Accept': 'application/json'}
    mock_session.get(MOCKED_URL_VARY, headers=cookie_headers)
    # v1 behavior: alternating versions overwrite each other
    assert mock_session.get(MOCKED_URL_VARY, headers={'Accept': 'text/plain'}).from_cache is False
    assert mock_session.get(MOCKED_URL_VARY, headers=cookie_headers).from_cache is False


# Additional edge cases
# ----------------------


def test_same_version_resolves_to_latest_200(vary_adapter, multi_version_session):
    """Out-of-order writes for the same version: the one committed last wins"""
    session = multi_version_session
    backend = session.cache
    h = {'Accept': 'a'}
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers=h)
    key = get_key(session)

    # Simulate two additional committed 200s for the same version; the second one is last
    session.get(MOCKED_URL_VARY, headers=h, force_refresh=True)
    vary_adapter['body'] = 'newest'
    session.get(MOCKED_URL_VARY, headers=h, force_refresh=True)
    assert backend.get_vary_response(key, h).text == 'newest'


def test_only_if_cached__matching_version(vary_adapter, multi_version_session):
    session = multi_version_session
    h = {'Accept': 'a'}
    session.get(MOCKED_URL_VARY, headers=h)
    r = session.get(MOCKED_URL_VARY, headers=h, only_if_cached=True)
    assert r.from_cache is True
    assert r.status_code == 200


def test_filter_fn_does_not_delete_other_versions(vary_adapter, multi_version_session):
    session = multi_version_session
    h1 = {'Accept': 'keep'}
    h2 = {'Accept': 'drop'}
    session.settings.filter_fn = lambda r: r.request.headers.get('Accept') != 'drop'
    session.get(MOCKED_URL_VARY, headers=h1)
    session.get(MOCKED_URL_VARY, headers=h2)

    assert session.get(MOCKED_URL_VARY, headers=h1).from_cache is True
    assert session.get(MOCKED_URL_VARY, headers=h2).from_cache is False


def test_retry_after_changed_set_returns_304_directly(vary_adapter, multi_version_session):
    """If the unconditional retry still returns a 304, it is returned as-is"""
    session = multi_version_session
    h = {'Accept': 'a'}
    vary_adapter['etag'] = ETAG
    vary_adapter['conditional_304'] = True
    vary_adapter['vary_304'] = 'Accept-Language'
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)

    # The unconditional retry also gets a 304
    vary_adapter['always_304'] = True
    r = session.get(MOCKED_URL_VARY, headers=h, refresh=True)
    # The retried response is a 304, returned directly rather than merged
    assert r.status_code == 304


def test_stale_while_revalidate_uses_same_versions(vary_adapter, multi_version_session):
    import time as _time

    session = multi_version_session
    session.settings.stale_while_revalidate = True
    h1 = {'Accept': 'a'}
    h2 = {'Accept': 'b'}
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers=h1, expire_after=-2)
    session.get(MOCKED_URL_VARY, headers=h2, expire_after=-2)

    vary_adapter['etag'] = None
    r = session.get(MOCKED_URL_VARY, headers=h1)
    assert r.from_cache is True and r.is_expired is True
    _time.sleep(0.3)
    assert session.get(MOCKED_URL_VARY, headers=h1).from_cache is True
    # The other version is untouched
    assert session.get(MOCKED_URL_VARY, headers=h2).from_cache is True


def test_case_insensitive_header_names(vary_adapter, multi_version_session):
    session = multi_version_session
    vary_adapter['vary'] = 'ACCEPT'
    h = {'accept': 'application/json'}
    session.get(MOCKED_URL_VARY, headers=h)
    assert session.get(MOCKED_URL_VARY, headers={'Accept': 'application/json'}).from_cache is True


def test_filter_fn_new_response_not_deleted_other_group(vary_adapter, multi_version_session):
    """A filtered-out new (network) response deletes only its own version token"""
    session = multi_version_session
    h_keep = {'Accept': 'keep'}
    h_drop = {'Accept': 'drop'}
    session.settings.filter_fn = lambda r: r.request.headers.get('Accept') != 'drop'
    # First, store a version that should be kept
    session.settings.filter_fn = None
    session.get(MOCKED_URL_VARY, headers=h_keep)
    session.settings.filter_fn = lambda r: r.request.headers.get('Accept') != 'drop'

    # A dropped new response: its own token is removed (there was none), the kept one stays
    session.get(MOCKED_URL_VARY, headers=h_drop)
    session.settings.filter_fn = None
    assert session.get(MOCKED_URL_VARY, headers=h_keep).from_cache is True


def test_delete_expired_versions(vary_adapter, multi_version_session):
    session = multi_version_session
    h = {'Accept': 'a'}
    # Store a version that is already expired by writing it with a past expiration
    vary_adapter['etag'] = ETAG
    response = session.get(MOCKED_URL_VARY, headers=h)
    key = get_key(session)
    session.cache.save_response(
        response, key, expires=utcnow() - timedelta(days=1), request_headers=h
    )
    assert session.cache.get_vary_response(key, h).is_expired is True
    session.cache.delete(expired=True)
    assert len(session.cache.responses) == 0
    assert session.cache.get_vary_group(key) is None


def test_shared_database_later_commit_wins(tmp_path):
    """When two connections commit different Vary sets, the later committed group is read"""
    db_path = str(tmp_path / 'mv.sqlite')
    backend_a = SQLiteCache(db_path, multi_version=True)
    backend_b = SQLiteCache(db_path, multi_version=True)
    adapter = requests_mock.Adapter()

    def session_for(backend):
        session = CachedSession(backend=backend)
        session.mount('mock://', adapter)
        return session

    session_a = session_for(backend_a)
    session_b = session_for(backend_b)
    adapter.register_uri('GET', 'mock://x/v', headers={'Vary': 'Accept'}, text='by-accept')
    key = backend_a.create_key(requests.Request('GET', 'mock://x/v'))

    # B commits first under Vary: Accept-Language
    adapter.register_uri(
        'GET', 'mock://x/v', headers={'Vary': 'Accept-Language'}, text='by-language'
    )
    session_b.get('mock://x/v', headers={'Accept-Language': 'en'}, force_refresh=True)
    assert backend_a.get_vary_group(key) == vary_set_key(['accept-language'])

    # A commits later under Vary: Accept; A's commit is the final one both connections read
    adapter.register_uri('GET', 'mock://x/v', headers={'Vary': 'Accept'}, text='by-accept')
    session_a.get('mock://x/v', headers={'Accept': 'json'}, force_refresh=True)
    assert backend_a.get_vary_group(key) == vary_set_key(['accept'])
    assert backend_b.get_vary_group(key) == vary_set_key(['accept'])
    # The version from B's old set is gone
    assert backend_b.get_vary_response(key, {'Accept-Language': 'en'}) is None
    assert backend_b.get_vary_response(key, {'Accept': 'json'}).text == 'by-accept'
    session_a.close()
    session_b.close()


def test_304_after_selected_deleted_resends_unconditionally(vary_adapter, multi_version_session):
    """When the selected version is deleted while its 304 is in flight, resend unconditionally"""
    session = multi_version_session
    h = {'Accept': 'a'}
    vary_adapter['etag'] = ETAG
    session.get(MOCKED_URL_VARY, headers=h, expire_after=-1)
    key = get_key(session)

    selected = session.cache.get_response(key, request_headers=h)
    # Simulate a concurrent delete of the whole group
    session.cache.delete(key)

    accepted = session.cache.merge_vary_response(selected, key, None, generation=None)
    assert accepted is False

    # And the invalidation path refuses to act on a deleted revision
    invalidated = session.cache.invalidate_vary_group(
        key, selected.vary_set, selected.vary_revision, selected.vary_variant_key
    )
    assert invalidated is False
