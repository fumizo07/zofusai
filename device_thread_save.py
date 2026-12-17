"""Explicit device import into saved posts, independent of cache eviction."""
import re

from device_thread_cache import _candidate_keys, _valid_text, validate_cache_write
from utils import normalize_for_search, parse_posted_at_value, simplify_thread_title


def validate_thread_save(data):
    if not isinstance(data, dict) or set(data) != {"thread_url", "title", "posts"}:
        raise ValueError("Invalid fields")
    title = data["title"]
    if not _valid_text(title, 512) or any(ord(c) < 32 for c in title):
        raise ValueError("Invalid title")
    key, posts = validate_cache_write({"thread_url": data["thread_url"], "posts": data["posts"]})
    return key, simplify_thread_title(title) or title.strip(), posts


def save_device_thread(key, title, posts):
    from sqlalchemy import text
    from db import SessionLocal
    from models import ThreadMeta, ThreadPost

    stem = re.sub(r"(?:p=1/)?(?:tp=1/(?:rcp=1/)?)?$", "", key)
    keys = _candidate_keys(stem)
    added = 0
    with SessionLocal.begin() as db:
        # Serialize device imports even when no row exists yet.
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": stem})
        urls = {url for url, in db.query(ThreadPost.thread_url).filter(
            ThreadPost.thread_url.in_(keys)).distinct()}
        if not urls:
            urls = {url for url, in db.query(ThreadMeta.thread_url).filter(ThreadMeta.thread_url.in_(keys))}
        target = next((url for url in keys if url in urls), stem)
        numbers = {p["post_no"] for p in posts if p["post_no"] is not None}
        existing = {no for no, in db.query(ThreadPost.post_no).filter(
            ThreadPost.thread_url.in_(keys), ThreadPost.post_no.in_(numbers))}
        bodies = set()
        if any(p["post_no"] is None for p in posts):
            bodies = {body for body, in db.query(ThreadPost.body).filter(ThreadPost.thread_url.in_(keys))}
            bodies.update(p["body"] for p in posts if p["post_no"] is not None)
        for p in posts:
            no, body, date = p["post_no"], p["body"], p["posted_at"]
            if no in existing or (no is None and body in bodies):
                continue
            if no is None:
                bodies.add(body)
            db.add(ThreadPost(
                thread_url=target, thread_title=title, post_no=no, body=body,
                posted_at=date, posted_at_dt=parse_posted_at_value(date or ""),
                anchors="," + ",".join(map(str, p["anchors"])) + "," if p["anchors"] else None,
                body_norm=normalize_for_search(body), thread_title_norm=normalize_for_search(title),
                tags_norm="", memo_norm=""))
            added += 1
    return {"thread_url": key, "received_count": len(posts), "added_count": added,
            "existing_count": len(posts) - added}
