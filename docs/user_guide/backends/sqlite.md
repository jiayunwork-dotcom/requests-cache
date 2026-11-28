(sqlite)=
# SQLite
```{image} ../../_static/sqlite.png
```
[SQLite](https://www.sqlite.org/) is a fast and lightweight SQL database engine that stores data
either in memory or in a single file on disk.

## Use Cases
Despite its simplicity, SQLite is a powerful tool. For example, it's the primary storage system for
a number of common applications including Firefox, Chrome, and many components of both Android and
iOS. It's well suited for caching, and requires no extra configuration or dependencies, which is why
it's used as the default backend for requests-cache.

## Usage Example
SQLite will be used as the default backend without providing any arguments. If you want to pass
extra connection options or just want to be explicit, initialize your session with a
{py:class}`.SQLiteCache` instance:
```python
>>> from requests_cache import CachedSession, SQLiteCache
>>> backend = SQLiteCache()
>>> session = CachedSession(backend=backend)
```

Or initialize it by alias:
```python
>>> session = CachedSession(backend='sqlite')
```

## Connection Options
This backend accepts any keyword arguments for {py:func}`sqlite3.connect`:
```python
>>> backend = SQLiteCache(timeout=30)
```

## Cache Files
- By default, a file named `http_cache.sqlite` will be created in the current working directory
- You can specify a different cache filename using the first positional argument to {py:class}`.SQLiteCache`
- If you specify a name without an extension, the default extension `.sqlite` will be used
- See {ref}`files` for general info on specifying cache paths

Example
```python
>>> backend = SQLiteCache('cache/http_cache.sqlite')
```

### In-Memory Caching
SQLite also supports [in-memory databases](https://www.sqlite.org/inmemorydb.html).
You can enable this (in "shared" memory mode) with the `use_memory` option:
```python
>>> backend = SQLiteCache(use_memory=True)
```

Or specify a memory URI with additional options:
```python
>>> backend = SQLiteCache(':file:memdb1?mode=memory')
```

Or just `:memory:`, if you are only using the cache from a single thread:
```python
>>> backend = SQLiteCache(':memory:')
```

## Performance
When working with average-sized HTTP responses (\< 1MB) and using a modern SSD for file storage, you
can expect speeds of around:
- Write: 2-8ms
- Read: 0.2-0.6ms

Of course, this will vary based on hardware specs, response size, and other factors.

The `fast_save` option can be used to increase cache write performance, but with the possibility of
data loss. See `pragma: synchronous <https://www.sqlite.org/pragma.html#pragma_synchronous>`_
for details.
```python
>>> backend = SQLiteCache(fast_save=True)
```

## Concurrency
SQLite supports concurrent access, so it is safe to use from a multi-threaded and/or multi-process
application. It supports unlimited concurrent reads. Writes, however, are queued and run in serial,
so if you need to make large volumes of concurrent requests, you may want to consider a different
backend that's specifically made for that kind of workload, like {py:class}`.RedisCache`.

One option to consider is `Write Ahead Logging <https://sqlite.org/wal.html>`_. This comes with a
number of tradeoffs, but most notably it allows read operations to not block writes. This can be
enabled with the `wal` option:
```python
>>> backend = SQLiteCache(wal=True)
```

(safe-clear)=
## Safe Clear Barrier
By default, {py:meth}`.BaseCache.clear` drops the cache tables immediately. If a request was
already in flight when the clear happened, its response can still be written to the cache
afterwards, effectively "resurrecting" the just-cleared entry.

The optional `safe_clear` barrier makes `clear()` a **logical deletion boundary** instead:
```python
>>> backend = SQLiteCache('http_cache.sqlite', safe_clear=True)
>>> session = CachedSession(backend=backend)
```

### How it works
* Before its first cache lookup, each outermost request acquires the current cache **generation**
  from a persistent table (`clear_barrier`) stored inside the same database file.
* A successful `clear()` deletes all response bodies and redirect indexes and increments the
  generation in a single committed transaction. The database file itself is not erased or rebuilt.
* A request keeps its acquired generation for its whole lifetime: internal redirects, retries,
  304 conditional revalidations and `stale_while_revalidate` background refreshes all inherit it,
  and never re-acquire a post-clear identity (including in a background thread).
* When a response is finally written, the write transaction first takes a reserved write lock
  (`BEGIN IMMEDIATE`) and only then re-checks the generation. If a `clear()` was committed after
  the request started, the whole write — response body **and** every redirect index — is
  discarded. The response is still returned to the caller; only the cache write is dropped.
* Requests that start after the clear acquire the new generation and cache normally, including
  new responses for the same cache keys. A discarded late write can never remove a result that a
  post-clear request has already written.
* The barrier is just an integer in the database, so it works across independent processes
  sharing the same SQLite file, and survives the clearer closing and reopening the database.
  Each `clear()` forms its own valid boundary; two consecutive clears produce two boundaries.
* No write lock is held while waiting on the network, and `clear()` does not wait for in-flight
  requests. If a process exits before a write or clear transaction commits, SQLite's rollback
  guarantees that no half-finished change is visible after reopening.

### Requirements and limitations
* Every session (in every process) that opens the database must set `safe_clear=True`. A session
  without the option bypasses the barrier and follows the original caching rules.
* The barrier governs cache actions performed through {py:class}`.CachedSession` and the backend's
  generation-aware {py:meth}`~.SQLiteCache.save_response` / {py:meth}`~.SQLiteCache.delete`.
  Direct manipulation of the `responses` / `redirects` dict-like storages remains unguarded, as
  before.
* Clearing is logical: deleted rows remain as free pages inside the database file until SQLite
  reuses them. Physical file size is not reclaimed (the default non-safe path may `VACUUM`).

```python
>>> # Typical pattern: hold a request across a clear, then release its late response
>>> backend = SQLiteCache('http_cache.sqlite', safe_clear=True)
>>> session = CachedSession(backend=backend)
>>> # ... request starts (generation 0), another thread calls backend.clear() ...
>>> # The late response is returned, but nothing is written back:
>>> session.cache.contains(url=url)
False
>>> # A fresh request afterwards caches under generation 1 as usual
```

(multi-version)=
## Multi-Version (`Vary`) Cache
Normally, a request key maps to a single cached response. When an origin serves several
representations of the same URL based on request headers (content negotiation), each response is
qualified by a `Vary` header. Without multi-version mode, alternating between two such
representations makes them overwrite each other: each request stores its own response, and the
next one for the other representation is a cache miss.

The optional `multi_version` mode keeps every `Vary`-qualified version of a response instead:
```python
>>> backend = SQLiteCache('http_cache.sqlite', multi_version=True)
>>> session = CachedSession(backend=backend)
>>> session.get(url, headers={'Accept': 'application/json'})  # sent once
>>> session.get(url, headers={'Accept': 'text/plain'})        # sent once, does not evict the above
>>> session.get(url, headers={'Accept': 'application/json'}).from_cache
True
>>> session.get(url, headers={'Accept': 'text/plain'}).from_cache
True
```

### How versions are matched
* These are the same request key as usual, so redirects, expiration, `filter_fn`, and the other
  matching settings still apply.
* Only direct `GET` `200` responses are eligible, under the same caching rules as the default
  behavior. Each version is identified by the request headers named in the response's `Vary`
  header.
* Field names are case-insensitive, and their order and duplicates are ignored. Values are
  compared **verbatim** (not normalized like `match_headers`). An absent header is a distinct
  version from a header present with an empty value.
* A response without `Vary` belongs to the empty set of headers.
* Multiple versions with the same set of `Vary` header names coexist. For the same version, the
  later committed `200` replaces the earlier one.
* The request headers used for matching are those the library received, **before** it adds
  conditional request headers (`If-None-Match` / `If-Modified-Since`) for revalidation.

### When the origin changes its `Vary` set
A version is only valid under the `Vary` set that was in effect when it was stored. If a new
response has a different set (including a different set of names), every version from the old
group is invalidated at the same time as the new set and new version take effect. A `Vary: *`
response also invalidates the old group, and the body itself is not stored.

All of these state changes are committed in one SQLite transaction. When multiple
processes/connections share the database file, the commit order decides: every session reads the
group written last, and that survives closing and reopening the database.

### Revalidation
A version is only used for revalidation (sending its `ETag` / `Last-Modified`) when it matches the
request's `Vary` headers. A `Vary` mismatch is a plain cache miss: the other version's validators
are not reused, and a `only_if_cached` / read-only request gets the library's normal "not cached"
response (a `504`).

A `304` without a `Vary` header keeps the selected set. A `304` with the same set may be merged, but
the merge is only written back if the selected record is still the exact revision that was read.

If a `304` changes the set (or has `Vary: *`), the whole old group is invalidated only when the
selected revision is still valid. In that case, and also when the selected revision was replaced
or deleted while the `304` was in flight, the request is sent once more **without** the conditional
headers. The retried `200` is processed like any other new response; if the retry also returns a
`304`, that `304` is returned directly.

Background revalidation (`stale_while_revalidate`) follows the same rules. No database write lock
is held while a request is waiting on the network.

### Redirects, refresh, and clearing
* Once a request follows a redirect, every later hop bypasses the cache. The whole chain is
  neither stored nor given a redirect alias.
* Normal reads, `refresh` / `force_refresh`, and the backend's `clear()` all operate on the same
  versions. `clear()` removes every group and version.
* The {ref}`safe-clear` barrier still applies: a response whose request started before a `clear()`
  cannot write a version afterwards.
* Sessions that don't enable `multi_version` keep the original single-response behavior.

```{warning}
The mode uses dedicated tables in the same SQLite file. Every session (in every process) that
opens that file must enable `multi_version=True`, and the file should not be shared with a session
that uses the default single-version mode.
```

## Hosting Services and Filesystem Compatibility
There are some caveats to using SQLite with some hosting services, based on what kind of storage is
available:

- NFS:
  - SQLite may be used on a NFS, but is usually only safe to use from a single process at a time.
    See the [SQLite FAQ](https://www.sqlite.org/faq.html#q5) for details.
  - PythonAnywhere is one example of a host that uses NFS-backed storage. Using SQLite from a
    multiprocess application will likely result in `sqlite3.OperationalError: database is locked`.
- Ephemeral storage:
  - Heroku [explicitly disables SQLite](https://devcenter.heroku.com/articles/sqlite3) on its dynos.
  - AWS [EC2](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/InstanceStorage.html),
    [Lambda (depending on configuration)](https://aws.amazon.com/blogs/compute/choosing-between-aws-lambda-data-storage-options-in-web-apps/),
    and some other AWS services use ephemeral storage that only persists for the lifetime of the
    instance. This is fine for short-term caching. For longer-term persistence, you can store the
    cache on an
    [attached EBS volume](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-attaching-volume.html).
