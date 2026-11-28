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
