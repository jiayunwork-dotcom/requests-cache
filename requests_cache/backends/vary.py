"""Internal helpers for the SQLite multi-version (``Vary``) cache mode.

A *group* identifies one resource (the normal request cache key) together with the set of
request header names named by the most recently submitted ``Vary`` header. Each *version* in the
group is identified by the exact values of those request headers.

Header field names are case-insensitive, and their order and duplicates don't matter (they are
canonicalized into a sorted, lowercased set). Header values are compared verbatim. A header that
is absent from the request is different from one that is present with an empty value.
"""

from __future__ import annotations

import json
from typing import Iterable, Mapping, Optional, Tuple

from requests.structures import CaseInsensitiveDict

from .._utils import decode

# Token returned by parse_vary() for a `Vary: *` header
VARY_ANY = '*'
# Separator between a request key and its version token in a version's storage key
VARY_ROW_SEP = '\x1e'

VaryNames = Tuple[str, ...]

# Tables used by the multi-version mode. They live in the same (dedicated) SQLite file as the
# regular cache tables, but all participating sessions must enable the mode.
VARY_GROUPS_TABLE = 'vary_groups'
VARY_VERSIONS_TABLE = 'vary_versions'
VARY_META_TABLE = 'vary_meta'
VARY_REVISION_KEY = 'revision'


def parse_vary(value: Optional[str]) -> Tuple[VaryNames, bool]:
    """Parse a ``Vary`` header value into normalized field names.

    Returns a ``(names, is_any)`` tuple. ``is_any`` is ``True`` when the header contains ``*``
    (alone or among other names), in which case ``names`` is empty. A missing or empty header is
    normalized to an empty set of names.
    """
    if value is None:
        return (), False
    names = [name.strip().lower() for name in decode(value).split(',')]
    names = [name for name in names if name]
    if VARY_ANY in names:
        return (), True
    return tuple(sorted(set(names))), False


def vary_set_key(names: Iterable[str]) -> str:
    """Get the canonical, persistable representation of a set of Vary field names"""
    return json.dumps(sorted(set(names)), separators=(',', ':'), ensure_ascii=False)


def vary_names(set_key: str) -> VaryNames:
    """Get the field names from a canonical Vary set key"""
    try:
        names = json.loads(set_key)
    except (TypeError, ValueError):
        return ()
    return tuple(names) if isinstance(names, list) else ()


def variant_key(set_key: str, headers: Mapping[str, str]) -> str:
    """Get the storage key for one version within a group.

    Only the headers named by the group's Vary set are considered. For each name, the token records
    whether the header was present and, if so, its exact value (no normalization). This makes a
    missing header distinct from an empty one.
    """
    headers = CaseInsensitiveDict(headers)
    parts = []
    for name in vary_names(set_key):
        if name in headers:
            parts.append([name, True, decode(headers[name])])
        else:
            parts.append([name, False, None])
    return json.dumps(parts, separators=(',', ':'), ensure_ascii=False)
