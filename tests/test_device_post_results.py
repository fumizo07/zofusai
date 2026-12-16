"""Synthetic Web/device comparison, never touch an external site or live DB."""
import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

os.environ["DATABASE_URL"] = "sqlite://"
from bs4 import BeautifulSoup
from fastapi import FastAPI
from fastapi.testclient import TestClient
from routers import external_search as web
from routers.device_search import create_device_search_router

AUTH = ("user", "fixture")
HEADERS = {"Origin": "https://testserver", "X-Personal-Search-Preview": "1"}
PATH = "/api/device/v1/threads/web-post-results"
URL = "https://bakusai.com/thr_res/acode=7/ctgid=103/bid=5922/tid=123456/"


def post(no, body, *anchors):
    return dict(post_no=no, body=body, anchors=list(anchors), posted_at=None)


class DeviceResults(unittest.TestCase):
    def setUp(self):
        app = FastAPI()
        app.include_router(web.router)
        app.include_router(create_device_search_router(*AUTH))
        self.client = TestClient(app)
        self.addCleanup(self.client.close)
        self.data = dict(thread_url=URL, title="架空", title_keyword="タイトル",
                         post_keyword="てすと", mode="", area="7", category="103",
                         board="5922", period="3m", posts=[
            post(1, "前"), post(2, "テスト ABC >>1 >>90 <script>x</script>", 1, 90),
            post(3, ">>2 返信", 2), post(4, ">>3 返信", 3),
            post(7, "後"), post(8, "範囲外"), post(9, "てすと 除外")])

    def device(self, **overrides):
        return self.client.post(PATH, auth=AUTH, headers=HEADERS, json={**self.data, **overrides})

    def test_same_results_as_original_post_route(self):
        for q, mode, count in [("てすと", "", 2), ("ＡＢＣ 後", "or", 2),
                               ("テスト Ａ*Ｃ", "and", 1), ("てすと -除外", "", 1),
                               ("-除外", "", 0), ("存在しない", "", 0)]:
            with self.subTest(q=q), patch.object(web, "_get_thread_title_cached", return_value="架空") as title, \
                 patch.object(web, "find_prev_next_thread_urls", return_value=(None, None)) as adjacent, \
                 patch.object(web, "get_thread_posts_cached", return_value=[
                     SimpleNamespace(**p) for p in self.data["posts"]]) as read:
                original = self.client.post("/thread_search/posts", data=dict(
                    selected_thread=URL, post_keyword=q, post_match_mode=mode, title_keyword="タイトル"))
                result = self.device(post_keyword=q, mode=mode)
                for call in (read, title, adjacent):
                    call.assert_called_once()
                self.assertEqual((original.status_code, result.status_code), (200, 200))
                a, b = [BeautifulSoup(r.text, "html.parser") for r in (original, result)]
                self.assertEqual(len(b.select(".result")), count)
                self.assertEqual(a.select("main > section")[2], b.select("main > section")[2])
                self.assertIsNotNone(a.select_one('form[action="/thread_search/save"]'))
                self.assertIsNone(b.select_one('form[action="/thread_search/save"]'))
                self.assertEqual(len(b.select('input[type="text"][name="post_keyword"]')), 3)
                self.assertEqual(len(b.select('a[href="#device-list"]')), 3)
                self.assertIsNone(b.select_one("main script"))
                self.assertEqual(result.headers["cache-control"], "no-store")
                self.assertEqual(result.headers["x-personal-search-results"], "1")
                if mode == "and":
                    self.assertEqual(len(b.select(".tree-item")), 2)
                    self.assertEqual(len(b.select(".context-line")), 5)
                    self.assertIn("rrid=90", b.select_one(".result-text a")["href"])
                    self.assertIsNotNone(b.select_one(".result-text mark"))

    def test_full_set_and_read_only_boundary(self):
        posts = [post(i, "対象") for i in range(1, 1001)]
        with patch("requests.sessions.Session.request", side_effect=AssertionError), \
             patch("db.SessionLocal", side_effect=AssertionError):
            result = self.device(posts=posts, post_keyword="対象")
        self.assertEqual(result.status_code, 200)
        self.assertIn("ヒットしたレス（1000件）", result.text)
        self.assertEqual(result.text.count('class="result"'), 1000)
        self.assertEqual(self.client.post(PATH, json=self.data).status_code, 401)
        self.assertEqual(self.client.post(PATH, auth=AUTH, json=self.data).status_code, 403)
        for change in [dict(thread_url="https://example.invalid/"), dict(mode="other"),
                       dict(posts=[post(1, ">>2")]), dict(posts=[]), dict(post_keyword=5),
                       dict(back_url="https://example.invalid/")]:
            self.assertEqual(self.device(**change).status_code, 422)
