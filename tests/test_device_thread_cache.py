"""Isolated cache/API tests. No configured production DB or outbound site."""
import os
import unittest
from datetime import datetime
from unittest.mock import patch, Mock

os.environ["DATABASE_URL"] = "sqlite://"
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from fastapi import FastAPI
from fastapi.testclient import TestClient
from device_thread_save import save_device_thread
from models import ThreadMeta, CachedThread, CachedPost, ThreadPost
from device_thread_cache import (
    validate_thread_url, validate_cache_write, read_device_thread_cache,
    write_device_thread_cache, CacheCapacityError, MAX_CACHE_BYTES,
)
from routers.device_search import create_device_search_router

BASE = "https://bakusai.com/thr_res/acode=7/ctgid=103/bid=410/tid=123456/"
AUTH = ("fixture-user", "fixture-password")
HEADERS = {"Origin": "https://testserver", "X-Personal-Search-Preview": "1"}
READ = "/api/device/v1/threads/web-cache-read"
SAVE = "/api/device/v1/threads/web-cache-save"


def post(no, body="架空 >>1", date=None):
    return {"post_no": no, "posted_at": date, "body": body,
            "anchors": [1] if ">>1" in body else []}


class CacheTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        CachedThread.__table__.create(self.engine)
        CachedPost.__table__.create(self.engine)
        ThreadMeta.__table__.create(self.engine)
        ThreadPost.__table__.create(self.engine)
        self.sessions = sessionmaker(bind=self.engine, autoflush=False)
        self.db_patch = patch("db.SessionLocal", self.sessions)
        self.db_patch.start()
        app = FastAPI()
        app.include_router(create_device_search_router(*AUTH,
            read_thread_cache=read_device_thread_cache, write_thread_cache=write_device_thread_cache,
            save_thread=save_device_thread))
        self.client = TestClient(app)

    def tearDown(self):
        self.client.close()
        self.db_patch.stop()
        self.engine.dispose()

    def test_partial_merge_readonly_and_no_overwrite(self):
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            initial = self.client.post(READ, json={"thread_url": BASE}, auth=AUTH, headers=HEADERS)
            self.assertEqual(initial.json()["posts"], [])
            self.assertEqual(initial.headers["cache-control"], "no-store")
            first = self.client.post(SAVE, json={"thread_url": BASE, "posts": [post(3), post(None)]}, auth=AUTH, headers=HEADERS)
            self.assertEqual(first.status_code, 200)
            self.assertEqual(first.json()["stored_count"], 2)
            self.assertFalse(first.json()["complete"])
            saved = self.client.post(SAVE, json={"thread_url": BASE+"p=1/tp=1/", "posts":[post(3,"different"), post(2), post(None)]}, auth=AUTH, headers=HEADERS)
            self.assertEqual(saved.status_code, 200)
            self.assertEqual(saved.json()["stored_count"], 3)
            self.assertEqual(saved.json()["thread_url"], BASE)
            snapshot = self.client.post(READ, json={"thread_url": BASE+"p=1/"}, auth=AUTH, headers=HEADERS).json()
        self.assertEqual([p["post_no"] for p in snapshot["posts"]], [2, 3, None])
        self.assertEqual(snapshot["posts"][1]["body"], "架空 >>1")
        self.assertIsNone(snapshot["fetched_at"])
        self.assertIsNotNone(snapshot["last_accessed_at"])
        self.assertFalse(snapshot["complete"])
        with self.sessions() as db:
            self.assertEqual(db.query(CachedThread).count(), 1)
            self.assertEqual(db.query(CachedPost).count(), 3)
            self.assertEqual(db.get(CachedThread, BASE).fetched_at, datetime(1970,1,1))

    def test_existing_web_rows_and_full_freshness_preserved(self):
        old = datetime(2026, 1, 1)
        with self.sessions() as db:
            db.add(CachedThread(thread_url=BASE, fetched_at=old, last_accessed_at=old))
            db.add(CachedPost(thread_url=BASE, post_no=7, posted_at="old", body="existing", anchors=None))
            db.commit()
        self.assertEqual(read_device_thread_cache(BASE)["posts"][0]["body"], "existing")
        write_device_thread_cache(BASE, [post(7), post(8)])
        with self.sessions() as db:
            self.assertEqual(db.get(CachedThread, BASE).fetched_at, old)
            self.assertGreater(db.get(CachedThread, BASE).last_accessed_at, old)
            self.assertEqual(db.query(CachedPost).filter_by(post_no=7).one().body, "existing")

    def test_completed_and_other_thread_isolation(self):
        posts = [post(n) for n in range(1,1001)]
        saved = self.client.post(SAVE, json={"thread_url":BASE, "posts":posts}, auth=AUTH, headers=HEADERS)
        self.assertEqual(saved.status_code,200)
        self.assertTrue(saved.json()["complete"])
        read = read_device_thread_cache(BASE)
        self.assertEqual(len(read["posts"]),1000)
        self.assertTrue(read["complete"])
        self.assertIsNotNone(read["fetched_at"])
        self.assertEqual(read_device_thread_cache(BASE.replace("123456","123457"))["posts"],[])
        self.assertEqual(read_device_thread_cache(BASE+"ttgid=42/")["posts"],[])

    def test_capacity_evicts_oldest_cache_only_and_keeps_new_partial(self):
        middle = BASE.replace("123456", "123457")
        newest = BASE.replace("123456", "123458")
        write_device_thread_cache(BASE, [post(1)])
        write_device_thread_cache(middle, [post(1)])
        with self.sessions() as db:
            db.get(CachedThread, BASE).last_accessed_at = datetime(2026, 1, 1)
            db.get(CachedThread, middle).last_accessed_at = datetime(2026, 2, 1)
            db.add(ThreadPost(thread_url=BASE, post_no=1, body="正式保存"))
            db.commit()
        with patch("constants.MAX_CACHED_THREADS", 2):
            result = self.client.post(SAVE, json={"thread_url":newest,"posts":[post(1)]}, auth=AUTH, headers=HEADERS)
            self.assertEqual(result.status_code,200)
            self.assertEqual(result.json()["stored_count"],1)
            self.assertFalse(result.json()["complete"])
        self.assertEqual(read_device_thread_cache(BASE)["posts"],[])
        self.assertEqual(len(read_device_thread_cache(middle)["posts"]),1)
        self.assertEqual(len(read_device_thread_cache(newest)["posts"]),1)
        self.assertIsNone(read_device_thread_cache(newest)["fetched_at"])
        with self.sessions() as db:
            self.assertEqual(db.query(CachedThread).count(),2)
            self.assertEqual(db.query(CachedPost).count(),2)
            self.assertEqual(db.query(ThreadPost).one().body,"正式保存")

    def test_recent_partial_caches_survive_successive_saves_at_capacity(self):
        # Model a full cache of older Web threads, then save three active
        # threads. The old epoch timestamp bug evicts the first two active
        # threads even though older Web cache entries are still present.
        old_keys = [BASE.replace("123456", str(200000+i)) for i in range(3)]
        new_keys = [BASE.replace("123456", str(300000+i)) for i in range(3)]
        with patch("constants.MAX_CACHED_THREADS", 3):
            for key in old_keys:
                write_device_thread_cache(key, [post(1)])
            with self.sessions() as db:
                for key in old_keys:
                    db.get(CachedThread, key).last_accessed_at = datetime(2000, 1, 1)
                db.commit()
            for key in new_keys:
                response = self.client.post(SAVE, json={"thread_url":key,"posts":[post(1),post(2)]}, auth=AUTH, headers=HEADERS)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["stored_count"], 2)
            for key in new_keys:
                snapshot = read_device_thread_cache(key)
                self.assertEqual([p["post_no"] for p in snapshot["posts"]], [1,2])
                self.assertIsNone(snapshot["fetched_at"])
                self.assertIsNotNone(snapshot["last_accessed_at"])
            for key in old_keys:
                self.assertEqual(read_device_thread_cache(key)["posts"], [])
        with self.sessions() as db:
            self.assertEqual(db.query(CachedThread).count(), 3)
            self.assertEqual(db.query(CachedPost).count(), 6)

    def test_partial_save_touches_access_but_read_does_not(self):
        old = datetime(2000, 1, 1)
        with self.sessions() as db:
            db.add(CachedThread(thread_url=BASE, fetched_at=old, last_accessed_at=old))
            db.add(CachedPost(thread_url=BASE, post_no=1, body="fixture"))
            db.commit()
        # A save with no new rows is still a recent use.
        result = write_device_thread_cache(BASE, [post(1)])
        self.assertEqual(result["stored_count"], 1)
        with self.sessions() as db:
            meta = db.get(CachedThread, BASE)
            self.assertEqual(meta.fetched_at, old)
            self.assertGreater(meta.last_accessed_at, old)
            accessed = meta.last_accessed_at
        read_device_thread_cache(BASE)
        with self.sessions() as db:
            self.assertEqual(db.get(CachedThread, BASE).last_accessed_at, accessed)

    def test_post_limit_is_per_thread_not_global(self):
        with patch("constants.MAX_CACHED_THREADS", 3):
            for key in (BASE, BASE.replace("123456","123457"), BASE.replace("123456","123458")):
                result = write_device_thread_cache(key,[post(n) for n in range(1,1001)])
                self.assertTrue(result["complete"])
                self.assertEqual(result["stored_count"],1000)
        with self.sessions() as db:
            self.assertEqual(db.query(CachedThread).count(),3)
            self.assertEqual(db.query(CachedPost).count(),3000)

    def test_per_thread_limit_does_not_evict_other_threads(self):
        other = BASE.replace("123456","123457")
        write_device_thread_cache(BASE,[post(1),post(2)])
        write_device_thread_cache(other,[post(1)])
        with patch("device_thread_cache.MAX_CACHE_POSTS",2), patch("constants.MAX_CACHED_THREADS",2):
            result = self.client.post(SAVE,json={"thread_url":BASE,"posts":[post(3)]},auth=AUTH,headers=HEADERS)
            self.assertEqual(result.status_code,409)
            self.assertEqual(result.json()["detail"],"Per-thread cached post limit exceeded")
        self.assertEqual(len(read_device_thread_cache(BASE)["posts"]),2)
        self.assertEqual(len(read_device_thread_cache(other)["posts"]),1)

    def test_eviction_and_insert_rollback_together(self):
        from device_thread_cache import _evict_device_cache_overflow
        other = BASE.replace("123456","123457")
        write_device_thread_cache(BASE,[post(1)])
        def fail_after_eviction(db, key, limit):
            _evict_device_cache_overflow(db,key,limit)
            raise RuntimeError("fixture")
        with patch("constants.MAX_CACHED_THREADS",1), patch("device_thread_cache._evict_device_cache_overflow",side_effect=fail_after_eviction):
            result = self.client.post(SAVE,json={"thread_url":other,"posts":[post(1)]},auth=AUTH,headers=HEADERS)
            self.assertEqual(result.status_code,503)
        self.assertEqual(len(read_device_thread_cache(BASE)["posts"]),1)
        self.assertEqual(read_device_thread_cache(other)["posts"],[])
        with self.sessions() as db:
            self.assertEqual(db.query(CachedThread).count(),1)
            self.assertEqual(db.query(CachedPost).count(),1)


    def test_invalid_requests_do_not_write(self):
        for path, data in [(READ,{"thread_url":BASE}),(SAVE,{"thread_url":BASE,"posts":[post(1)]})]:
            self.assertEqual(self.client.post(path,json=data,headers=HEADERS).status_code,401)
            self.assertEqual(self.client.post(path,json=data,auth=AUTH,headers={**HEADERS,"Origin":"https://evil.invalid"}).status_code,403)
            self.assertEqual(self.client.post(path,json=data,auth=AUTH).status_code,403)
        for bad in [BASE+"p=2/",BASE+"?secret=x",BASE.replace("bakusai.com","evil.invalid"),BASE.replace("https://","https://user:secret@")]:
            self.assertEqual(self.client.post(SAVE,json={"thread_url":bad,"posts":[post(1)]},auth=AUTH,headers=HEADERS).status_code,422)
        for posts in [[],[post(True)], [{**post(1),"anchors":[2]}], [post(1),post(1,"different")], [post(0)], [post(1,"")], [post(1,"a"*20001)]]:
            self.assertEqual(self.client.post(SAVE,json={"thread_url":BASE,"posts":posts},auth=AUTH,headers=HEADERS).status_code,422)
        self.assertEqual(self.client.post(SAVE,content=b"x"*(MAX_CACHE_BYTES+1),auth=AUTH,headers={**HEADERS,"Content-Type":"application/json"}).status_code,413)
        with self.sessions() as db:
            self.assertEqual(db.query(CachedThread).count(),0)
            self.assertEqual(db.query(CachedPost).count(),0)

    def test_database_failure_no_retry(self):
        failed=Mock(side_effect=RuntimeError("private"))
        app=FastAPI()
        app.include_router(create_device_search_router(*AUTH,write_thread_cache=failed))
        with TestClient(app) as client:
            response=client.post(SAVE,json={"thread_url":BASE,"posts":[post(1)]},auth=AUTH,headers=HEADERS)
        self.assertEqual(response.status_code,503)
        self.assertNotIn("private",response.text)
        failed.assert_called_once()


    def test_explicit_import(self):
        path = "/api/device/v1/threads/web-thread-save"
        payload = {"thread_url": BASE + "p=1/", "title": "架空｜テスト",
                   "posts": [post(1, "changed"), post(2, date="2026/01/01 12:34"), post(3)]}
        def send(**changes):
            return self.client.post(path, json={**payload, **changes}, auth=AUTH, headers=HEADERS)
        self.assertEqual(self.client.post(path, json=payload, headers=HEADERS).status_code, 401)
        self.assertEqual(self.client.post(path, json=payload, auth=AUTH).status_code, 403)
        for invalid in [dict(title=" "), dict(posts=[]), dict(tags="bad"),
                        dict(posts=[post(1), post(1, "different")]), dict(thread_url="https://example.org/")]:
            self.assertEqual(send(**invalid).status_code, 422)
        with self.sessions.begin() as db:
            db.add(ThreadMeta(thread_url=BASE, label="keep"))
            db.add(ThreadPost(thread_url=BASE, post_no=1, body="original", tags="tag", memo="memo"))
            db.add(ThreadPost(thread_url=BASE, post_no=3, body="third"))
        with patch("socket.create_connection", side_effect=AssertionError("network")):
            response = send()
            self.assertEqual(response.json(), {"thread_url": BASE + "p=1/", "received_count": 3,
                                               "added_count": 1, "existing_count": 2})
            self.assertEqual(response.headers["cache-control"], "no-store")
            self.assertEqual(send(thread_url=BASE).json()["added_count"], 0)
        with self.sessions() as db:
            first, second, third = db.query(ThreadPost).order_by(ThreadPost.post_no).all()
            self.assertEqual((first.body, first.tags, first.memo), ("original", "tag", "memo"))
            self.assertEqual(db.query(ThreadMeta).one().label, "keep")
            self.assertEqual((second.thread_url, second.thread_title, second.anchors), (BASE, "架空", ",1,"))
            self.assertIsNotNone(second.posted_at_dt)
            self.assertIn("架空", second.body_norm)
            self.assertEqual(db.query(CachedPost).count(), 0)
        with patch("device_thread_save.normalize_for_search", side_effect=["a", "b", RuntimeError("private")]):
            error = send(posts=[post(4), post(5)])
            self.assertEqual(error.status_code, 503)
            self.assertNotIn("private", error.text)
        with self.sessions() as db:
            self.assertEqual(db.query(ThreadPost).count(), 3)


if __name__ == "__main__":
    unittest.main()
