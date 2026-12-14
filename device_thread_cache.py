"""Device cache I/O: existing tables only, no scraping or schema changes."""
from __future__ import annotations

import re
from datetime import datetime
from urllib.parse import urlsplit

from thread_post_parser import extract_anchors

MAX_CACHE_BYTES = 2 * 1024 * 1024
MAX_CACHE_POSTS = 2000
MAX_POST_NO = 2147483647
_UNCHECKED = datetime(1970, 1, 1)
_THREAD = re.compile(
    r"https://(?:www\.)?bakusai\.com/(?:thr_res|thr_res_show)/"
    r"(?:acode=[0-9]{1,12}/)?(?:ctgid=[0-9]{1,12}/)?(?:bid=[0-9]{1,12}/)?"
    r"tid=[0-9]{1,20}/(?:ttgid=[0-9]{1,20}/)?"
    r"(?:p=1/)?(?:tp=1/(?:rcp=1/)?)?"
)


class CacheCapacityError(Exception):
    """Per-thread post limit exceeded (not the shared thread-count limit)."""


def validate_thread_url(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 512:
        raise ValueError("Invalid thread URL")
    if not value.endswith("/"):
        value += "/"
    if not _THREAD.fullmatch(value):
        raise ValueError("Invalid thread URL")
    # Same canonical route normalization as services._canonicalize_thread_url_key.
    return value.replace("/thr_res_show/", "/thr_res/")


def _valid_text(value, limit, *, empty=False):
    return (isinstance(value, str) and len(value) <= limit
            and (empty or bool(value.strip()))
            and not any(c == "\x00" or 0xD800 <= ord(c) <= 0xDFFF for c in value))


def validate_cache_read(data):
    if not isinstance(data, dict) or set(data) != {"thread_url"}:
        raise ValueError("Expected thread_url")
    return validate_thread_url(data["thread_url"])


def validate_cache_write(data):
    if not isinstance(data, dict) or set(data) != {"thread_url", "posts"}:
        raise ValueError("Expected thread_url and posts")
    key = validate_thread_url(data["thread_url"])
    posts = data["posts"]
    if not isinstance(posts, list) or not 1 <= len(posts) <= MAX_CACHE_POSTS:
        raise ValueError("Invalid post count")
    unique = {}
    for post in posts:
        if not isinstance(post, dict) or set(post) != {"post_no", "posted_at", "body", "anchors"}:
            raise ValueError("Invalid post")
        no, date, body, anchors = (post[k] for k in ("post_no", "posted_at", "body", "anchors"))
        if no is not None and (type(no) is not int or not 1 <= no <= MAX_POST_NO):
            raise ValueError("Invalid post number")
        if date is not None and not _valid_text(date, 200, empty=True):
            raise ValueError("Invalid date")
        if not _valid_text(body, 20000):
            raise ValueError("Invalid body")
        if (not isinstance(anchors, list) or len(anchors) > 1000
                or any(type(a) is not int or not 0 <= a <= MAX_POST_NO for a in anchors)):
            raise ValueError("Invalid anchors")
        # Reuse the parser's anchor contract rather than trusting a client list.
        if sorted(set(anchors)) != extract_anchors(body):
            raise ValueError("Anchors do not match body")
        row = {"post_no": no, "posted_at": date, "body": body.strip(), "anchors": sorted(set(anchors))}
        identity = ("number", no) if no is not None else ("unknown", date, row["body"])
        if identity in unique and unique[identity] != row:
            raise ValueError("Conflicting duplicate post")
        unique[identity] = row
    return key, list(unique.values())


def _candidate_keys(key):
    # Read only exact, known first-page URL variants. Keep host, numeric IDs,
    # and any established ttgid unchanged. Do not combine different cache keys.
    stem = re.sub(r"(?:p=1/)?(?:tp=1/(?:rcp=1/)?)?$", "", key)
    canonical = list(dict.fromkeys([
        key, stem, stem + "p=1/", stem + "tp=1/",
        stem + "p=1/tp=1/", stem + "tp=1/rcp=1/",
        stem + "p=1/tp=1/rcp=1/",
    ]))
    return canonical + [u.replace("/thr_res/", "/thr_res_show/") for u in canonical]


def _complete(posts):
    numbers = {p["post_no"] for p in posts}
    return bool(numbers) and None not in numbers and min(numbers) == 1 and max(numbers) >= 1000 and len(numbers) == max(numbers)


def _resolve_key(db, key):
    from models import CachedThread
    candidates = _candidate_keys(key)
    existing = {row[0] for row in db.query(CachedThread.thread_url)
                .filter(CachedThread.thread_url.in_(candidates)).all()}
    return next((candidate for candidate in candidates if candidate in existing), key)


def _load_posts(db, key):
    from models import CachedPost
    from utils import parse_anchors_csv
    rows = (db.query(CachedPost).filter(CachedPost.thread_url == key)
            .order_by(CachedPost.post_no.asc().nullslast(), CachedPost.id.asc())
            .limit(MAX_CACHE_POSTS + 1).all())
    if len(rows) > MAX_CACHE_POSTS:
        raise CacheCapacityError()
    return [{"post_no": row.post_no, "posted_at": row.posted_at, "body": row.body,
             "anchors": parse_anchors_csv(row.anchors)} for row in rows]


def _snapshot(db, key):
    from models import CachedThread
    meta = db.get(CachedThread, key)
    posts = _load_posts(db, key)
    def utc(value):
        return value.isoformat(timespec="seconds") + "Z" if value and value != _UNCHECKED else None
    return {"thread_url": key, "posts": posts, "complete": _complete(posts),
            "fetched_at": utc(meta.fetched_at) if meta else None,
            "last_accessed_at": utc(meta.last_accessed_at) if meta else None}


def read_device_thread_cache(key):
    # Only this worker opens a DB session. Read does not call Web refresh,
    # migrate keys, touch access timestamps, or make an external request.
    from db import SessionLocal
    with SessionLocal() as db:
        return _snapshot(db, _resolve_key(db, key))


def _insert_for(db, model):
    # SQLite is supported only for isolated regression fixtures.
    if db.get_bind().dialect.name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert
    else:
        from sqlalchemy.dialects.postgresql import insert
    return insert(model)


def _evict_device_cache_overflow(db, keep_key, limit):
    """Apply the Web cache age order, excluding the thread just saved.

    This runs in the caller's transaction; failures roll back both the new
    write and the eviction. Only the two temporary cache tables are touched.
    """
    from models import CachedThread, CachedPost
    over = db.query(CachedThread).count() - limit
    if over <= 0:
        return
    victims = (db.query(CachedThread.thread_url)
               .filter(CachedThread.thread_url != keep_key)
               .order_by(CachedThread.last_accessed_at.asc(), CachedThread.thread_url.asc())
               .limit(over).all())
    keys = [row[0] for row in victims]
    if len(keys) != over:
        raise RuntimeError("Cannot enforce thread cache capacity")
    db.query(CachedPost).filter(CachedPost.thread_url.in_(keys)).delete(synchronize_session=False)
    db.query(CachedThread).filter(CachedThread.thread_url.in_(keys)).delete(synchronize_session=False)


def write_device_thread_cache(key, posts):
    """Merge posts and evict oldest temporary caches atomically if over capacity."""
    from db import SessionLocal
    from constants import MAX_CACHED_THREADS
    from models import CachedThread, CachedPost

    with SessionLocal() as db:
        # Serialize cache writers on PostgreSQL, including the existing Web
        # writer. Lock both cache tables before changing any rows so the
        # count, insertion and eviction cannot race another write. Readers
        # remain allowed. No network calls occur inside this transaction.
        if db.get_bind().dialect.name == "postgresql":
            from sqlalchemy import text
            db.execute(text("LOCK TABLE cached_threads, cached_posts IN SHARE ROW EXCLUSIVE MODE"))
        key = _resolve_key(db, key)
        if db.get(CachedThread, key) is None:
            db.execute(_insert_for(db, CachedThread).values(
                thread_url=key, fetched_at=_UNCHECKED, last_accessed_at=_UNCHECKED
            ).on_conflict_do_nothing(index_elements=[CachedThread.thread_url]))
        # Serialize device writes to one cache key on PostgreSQL. Unknown
        # numbers use the same date/body deduplication as the existing Web cache.
        meta = db.query(CachedThread).filter_by(thread_url=key).with_for_update().one()
        existing = _load_posts(db, key)
        numbered = {p["post_no"] for p in existing if p["post_no"] is not None}
        unknown = {(p["posted_at"], p["body"]) for p in existing if p["post_no"] is None}
        new = [p for p in posts if (p["post_no"] not in numbered if p["post_no"] is not None
                                     else (p["posted_at"], p["body"]) not in unknown)]
        if len(existing) + len(new) > MAX_CACHE_POSTS:
            raise CacheCapacityError()
        rows = [{"thread_url": key, "post_no": p["post_no"], "posted_at": p["posted_at"],
                 "body": p["body"], "anchors": "," + ",".join(map(str, p["anchors"])) + "," if p["anchors"] else None}
                for p in new]
        if rows:
            db.execute(_insert_for(db, CachedPost).values(rows).on_conflict_do_nothing(
                index_elements=[CachedPost.thread_url, CachedPost.post_no]))
        # Every successful save is a recent cache use, independent of whether
        # it establishes full freshness. Otherwise partial caches remain at
        # the unchecked epoch and are preferentially evicted at capacity.
        now = datetime.utcnow()
        meta.last_accessed_at = now
        if _complete(posts):
            meta.fetched_at = now
        db.flush()
        snapshot = _snapshot(db, key)
        _evict_device_cache_overflow(db, key, MAX_CACHED_THREADS)
        db.commit()
        return {"cache_saved": True, "thread_url": key,
                "received_count": len(posts), "stored_count": len(snapshot["posts"]),
                "complete": snapshot["complete"]}
