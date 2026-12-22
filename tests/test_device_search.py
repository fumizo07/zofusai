import unittest
from unittest.mock import Mock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from routers.device_search import MAX_BODY_BYTES, create_device_search_router

from constants import (
    AREA_OPTIONS, AREA_BOARD_PREFIXES, BOARD_CATEGORY_OPTIONS, BOARD_MASTER,
    DEFAULT_AREA, DEFAULT_PERIOD, DEFAULT_BOARD_CATEGORY, DEFAULT_BOARD_ID_BY_CATEGORY, PERIOD_OPTIONS,
)

OPTIONS_PATH = "/api/device/v1/external-search/options"
WEB_PATH = "/api/device/v1/external-search/web-preview"
WEB_HEADERS = {"Origin": "https://testserver", "X-Personal-Search-Preview": "1", "Sec-Fetch-Site": "same-origin"}
PATH = "/api/device/v1/external-search/parse"
AUTH = ("fixture-user", "fixture-password")
HTML = (
    '<html><body><article><a href="/thr_res/id=100/">架空テスト</a>'
    '<span>最新レス投稿日時 2026/12/11 12:00</span></article></body></html>'
)


def client_for(user=AUTH[0], password=AUTH[1], record_history=None):
    app = FastAPI()
    app.include_router(create_device_search_router(user, password, record_history=record_history))
    return TestClient(app)


def payload(**changes):
    return {"html": HTML, "keyword": "テスト", "period": "all", **changes}


class DeviceSearchTests(unittest.TestCase):
    def setUp(self):
        self.client = client_for()

    def test_thread_page_parse_is_readonly(self):
        record = Mock()
        client = client_for(record_history=record)
        path = "/api/device/v1/threads/web-page-parse"
        url = "https://bakusai.com/thr_res/acode=7/ctgid=103/bid=5922/tid=123456/p=1/"
        html = '<html><title>架空</title><article><span class="resnumb">#3</span><time>2026/12/12 12:34</time><div class="resbody">架空 &gt;&gt;1</div></article></html>'
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            response = client.post(path, json={"url":url,"html":html}, auth=AUTH, headers=WEB_HEADERS)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(response.json(), {"source_url":url,"title":"架空","posts":[{"post_no":3,"posted_at":"2026/12/12 12:34","body":"架空 >>1","anchors":[1]}],"next_page_url":None})
        record.assert_not_called()

    def test_thread_page_parse_tp_links_readonly(self):
        record = Mock()
        client = client_for(record_history=record)
        path = "/api/device/v1/threads/web-page-parse"
        base = "https://bakusai.com/thr_res/acode=7/ctgid=103/bid=5922/tid=123456/"
        from urllib.parse import urlsplit
        for url, next_url in ((base+"p=1/", base+"p=2/tp=7/"),
                              (base+"ttgid=42/p=1/", base+"p=2/tp=7/"),
                              (base.replace("/thr_res/", "/thr_res_show/")+"p=1/", base+"p=2/tp=7/"),
                              (base.replace("/thr_res/", "/thr_res_show/")+"ttgid=42/p=1/", base+"p=2/tp=7/"),
                              (base+"p=2/tp=7/", base+"p=3/tp=7/"),
                              (base+"ttgid=42/p=2/", base+"p=3/tp=7/"),
                              (base+"ttgid=42/p=19/", base+"p=20/tp=7/")):
            html = '<article><span class="resnumb">#3</span><div class="resbody">架空</div></article>'
            html += f'<a href="{urlsplit(next_url).path}">next</a>'
            with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
                response = client.post(path, json={"url":url,"html":html}, auth=AUTH, headers=WEB_HEADERS)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["source_url"], url)
            self.assertEqual(response.json()["next_page_url"], next_url)
            self.assertEqual(response.headers["cache-control"], "no-store")
        record.assert_not_called()

    def test_thread_page_parse_rejects_invalid_requests(self):
        record = Mock()
        client = client_for(record_history=record)
        path = "/api/device/v1/threads/web-page-parse"
        data = {"url":"https://bakusai.com/thr_res/tid=123456/p=1/","html":'<article><div class="resbody">架空</div></article>'}
        self.assertEqual(client.post(path, json=data, headers=WEB_HEADERS).status_code, 401)
        self.assertEqual(client.post(path, json=data, auth=AUTH, headers={**WEB_HEADERS,"Origin":"https://evil.invalid"}).status_code, 403)
        self.assertEqual(client.post(path, json=data, auth=AUTH).status_code, 403)
        for change in ({"url":"https://evil.invalid/thr_res/tid=1/"},{"html":"<html>unknown</html>"},{"html":None},{"url":[]},{"page":2}):
            self.assertEqual(client.post(path, json={**data,**change}, auth=AUTH, headers=WEB_HEADERS).status_code, 422)
        self.assertEqual(client.post(path, content=b"x"*(MAX_BODY_BYTES+1), auth=AUTH, headers={**WEB_HEADERS,"Content-Type":"application/json"}).status_code, 413)
        record.assert_not_called()

    def test_ranking_api_is_readonly_and_reuses_board_master(self):
        record = Mock()
        client = client_for(record_history=record)
        path = "/api/device/v1/external-search/web-ranking-parse"
        html = '<dl class="brdRanking">' + (
            '<div class="thr_rankingTab"><dd><a href="/thr_res/id=100/">1 架空 閲覧数 10 レス数 2</a></dd></div>' * 3
        ) + '</dl>'
        data = {"html":html,"area":"7","category":"103","board":"5922"}
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            result = client.post(path, json=data, auth=AUTH, headers=WEB_HEADERS)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.headers["cache-control"], "no-store")
        self.assertEqual(result.json()["ranking"]["kyujo"], [{"name":"架空","url":"https://bakusai.com/thr_res/id=100/"}])
        self.assertEqual(result.json()["board_label"], next(b["label"] for b in BOARD_MASTER["103"] if b["id"] == "5922"))
        self.assertEqual(result.json()["cache_ttl_seconds"], 1800)
        record.assert_not_called()

    def test_ranking_api_rejects_invalid_requests(self):
        record = Mock()
        client = client_for(record_history=record)
        path = "/api/device/v1/external-search/web-ranking-parse"
        html = '<dl class="brdRanking">' + (
            '<div class="thr_rankingTab"><dd><a href="/thr_res/id=100/">1 架空 閲覧数 10 レス数 2</a></dd></div>' * 3
        ) + '</dl>'
        data = {"html":html,"area":"7","category":"103","board":"5922"}
        self.assertEqual(client.post(path, json=data, headers=WEB_HEADERS).status_code, 401)
        self.assertEqual(client.post(path, json=data, auth=AUTH, headers={**WEB_HEADERS,"Origin":"https://evil.invalid"}).status_code, 403)
        self.assertEqual(client.post(path, json=data, auth=AUTH).status_code, 403)
        for changed in [{"area":"18"},{"board":"wrong"},{"category":[]},{"html":"<html>unknown</html>"},{"html":None},{"url":"https://evil.invalid"}]:
            self.assertEqual(client.post(path, json={**data,**changed}, auth=AUTH, headers=WEB_HEADERS).status_code, 422)
        self.assertEqual(client.post(path, content=b"x"*(MAX_BODY_BYTES+1), auth=AUTH, headers={**WEB_HEADERS,"Content-Type":"application/json"}).status_code, 413)
        record.assert_not_called()

    def test_history_only_after_successful_parse(self):
        record = Mock(return_value={"history_saved": True, "history": []})
        client = client_for(record_history=record)
        conditions = {"area":"7","period":"all","category":"103","board":"5922","keyword":"テスト"}
        headers = WEB_HEADERS
        base = "/api/device/v1/external-search/"
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            preflight = client.post(base+"web-validate", json=conditions, auth=AUTH, headers=headers)
            self.assertEqual(preflight.json(), {"conditions":conditions})
            self.assertEqual(client.post(WEB_PATH, json=payload(), auth=AUTH, headers=headers).status_code, 200)
            record.assert_not_called()
            result = client.post(base+"web-search", json={**conditions,"html":HTML}, auth=AUTH, headers=headers)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json()["results"][0]["title"], "架空テスト")
        self.assertTrue(result.json()["history_saved"])
        record.assert_called_once_with(**conditions)

    def test_history_guards_and_failure(self):
        record = Mock(side_effect=RuntimeError("test failure"))
        client = client_for(record_history=record)
        path = "/api/device/v1/external-search/web-search"
        data = {"area":"7","period":"all","category":"103","board":"5922","keyword":"テスト","html":HTML}
        for changed in [{"area":"18"},{"category":"136"},{"board":"invalid"},{"period":"bad"},{"keyword":""},{"keyword":"x"*81},{"html":"<html>unknown</html>"}]:
            self.assertEqual(client.post(path, json={**data,**changed}, auth=AUTH, headers=WEB_HEADERS).status_code, 422)
        self.assertEqual(client.post(path, json=data, headers=WEB_HEADERS).status_code, 401)
        self.assertEqual(client.post(path, json=data, auth=AUTH, headers={**WEB_HEADERS,"Origin":"https://evil.invalid"}).status_code, 403)
        self.assertEqual(self.client.post(path, json=data, auth=AUTH, headers=WEB_HEADERS).status_code, 503)
        record.assert_not_called()
        result = client.post(path, json=data, auth=AUTH, headers=WEB_HEADERS)
        self.assertEqual(result.status_code, 200)
        self.assertFalse(result.json()["history_saved"])
        self.assertEqual(len(result.json()["results"]), 1)
        record.assert_called_once()

    def test_validation_is_readonly_and_requires_auth(self):
        record = Mock()
        client = client_for(record_history=record)
        path = "/api/device/v1/external-search/web-validate"
        conditions = {"area":"7","period":"all","category":"103","board":"5922","keyword":"テスト"}
        self.assertEqual(client.post(path, json=conditions, headers=WEB_HEADERS).status_code, 401)
        self.assertEqual(client.post(path, json=conditions, auth=AUTH, headers={**WEB_HEADERS,"Origin":"null"}).status_code, 403)
        self.assertEqual(client.post(path, json={**conditions,"area":"18"}, auth=AUTH, headers=WEB_HEADERS).status_code, 422)
        self.assertEqual(client.post(path, json=conditions, auth=AUTH, headers=WEB_HEADERS).status_code, 200)
        record.assert_not_called()

    def test_osaka_shop_boards_are_selectable_only_in_osaka(self):
        options = self.client.get(OPTIONS_PATH, auth=AUTH).json()
        labels = {b["id"]: b["label"] for b in options["boards"]["136"]}
        self.assertEqual(DEFAULT_BOARD_ID_BY_CATEGORY["136"], "1714")
        path = "/api/device/v1/external-search/web-validate"
        for board, region in (("1714", "キタ・北摂近郊"), ("6066", "中央・東部"), ("6067", "ミナミ・泉州")):
            with self.subTest(board=board):
                self.assertEqual(labels[board], region + "メンエス・リフレ・癒し・お店")
                conditions = dict(area="7", period="all", category="136", board=board, keyword="テスト")
                for area, status in (("7", 200), ("18", 422)):
                    response = self.client.post(path, json={**conditions, "area": area}, auth=AUTH, headers=WEB_HEADERS)
                    self.assertEqual(response.status_code, status)

    def test_options_reuse_existing_search_constants(self):
        response = self.client.get(OPTIONS_PATH, auth=AUTH)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertEqual(response.json(), {
            "areas": AREA_OPTIONS,
            "periods": PERIOD_OPTIONS,
            "categories": BOARD_CATEGORY_OPTIONS,
            "boards": BOARD_MASTER,
            "area_board_prefixes": AREA_BOARD_PREFIXES,
            "defaults": {"area": DEFAULT_AREA, "period": DEFAULT_PERIOD,
                         "category": DEFAULT_BOARD_CATEGORY,
                         "board_by_category": DEFAULT_BOARD_ID_BY_CATEGORY},
        })

    def test_options_requires_native_auth(self):
        self.assertEqual(self.client.get(OPTIONS_PATH).status_code, 401)
        self.assertEqual(self.client.get(OPTIONS_PATH, auth=("wrong", "wrong")).status_code, 401)
        self.assertEqual(client_for("", "").get(OPTIONS_PATH).status_code, 503)
        self.assertEqual(self.client.get(OPTIONS_PATH, auth=AUTH, headers={"Origin": "https://example.invalid"}).status_code, 403)

    def test_web_preview_reuses_parser_and_auth(self):
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            response = self.client.post(WEB_PATH, json=payload(), auth=AUTH, headers=WEB_HEADERS)
        native = self.client.post(PATH, json=payload(), auth=AUTH)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), native.json())
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertNotIn("access-control-allow-origin", response.headers)

    def test_web_preview_requires_auth(self):
        self.assertEqual(self.client.post(WEB_PATH, json=payload(), headers=WEB_HEADERS).status_code, 401)
        self.assertEqual(self.client.post(WEB_PATH, json=payload(), headers=WEB_HEADERS, auth=("wrong", "wrong")).status_code, 401)
        self.assertEqual(client_for("", "").post(WEB_PATH, json=payload(), headers=WEB_HEADERS).status_code, 503)

    def test_web_preview_rejects_other_origins(self):
        for origin in ["https://evil.invalid", "http://testserver", "https://testserver.evil.invalid",
                       "https://testserver:444", "null", "https://testserver/"]:
            with self.subTest(origin=origin):
                response = self.client.post(WEB_PATH, json=payload(), auth=AUTH,
                                            headers={**WEB_HEADERS, "Origin": origin})
                self.assertEqual(response.status_code, 403)
        self.assertEqual(self.client.post(WEB_PATH, json=payload(), auth=AUTH,
                         headers={"X-Personal-Search-Preview": "1"}).status_code, 403)
        self.assertEqual(self.client.post(WEB_PATH, json=payload(), auth=AUTH,
                         headers={"Origin": "https://testserver"}).status_code, 403)
        for site in ["cross-site", "same-site", "none"]:
            self.assertEqual(self.client.post(WEB_PATH, json=payload(), auth=AUTH,
                             headers={**WEB_HEADERS, "Sec-Fetch-Site": site}).status_code, 403)
        # Do not accept an untrusted forwarded host in place of Host.
        self.assertEqual(self.client.post(WEB_PATH, json=payload(), auth=AUTH,
                         headers={**WEB_HEADERS, "Origin": "https://evil.invalid",
                                  "X-Forwarded-Host": "evil.invalid"}).status_code, 403)

    def test_web_preview_supports_older_webview_without_fetch_metadata(self):
        response = self.client.post(WEB_PATH, json=payload(), auth=AUTH,
                                    headers={"Origin": "https://testserver", "X-Personal-Search-Preview": "1"})
        self.assertEqual(response.status_code, 200)

    def test_web_preview_keeps_payload_guards(self):
        self.assertEqual(self.client.post(WEB_PATH, json=payload(html="<html>unknown</html>"),
                         auth=AUTH, headers=WEB_HEADERS).status_code, 422)
        self.assertEqual(self.client.post(WEB_PATH, json=payload(period="invalid"),
                         auth=AUTH, headers=WEB_HEADERS).status_code, 422)
        self.assertEqual(self.client.post(WEB_PATH, content="x" * (MAX_BODY_BYTES + 1),
                         auth=AUTH, headers={**WEB_HEADERS, "Content-Type": "application/json"}).status_code, 413)
        self.assertEqual(self.client.post(WEB_PATH, content="x", auth=AUTH,
                         headers=WEB_HEADERS).status_code, 415)

    def test_success_and_no_network(self):
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            response = self.client.post(PATH, json=payload(), auth=AUTH)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"results": [{
            "title": "架空テスト",
            "url": "https://bakusai.com/thr_res/id=100/",
            "last_post_at_str": "2026-12-11 12:00",
        }]})
        self.assertEqual(response.headers["cache-control"], "no-store")

    def test_no_match_after_recognized_rows(self):
        response = self.client.post(PATH, json=payload(keyword="別の語"), auth=AUTH)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"results": []})

    def test_auth_required(self):
        self.assertEqual(self.client.post(PATH, json=payload()).status_code, 401)
        self.assertEqual(self.client.post(PATH, json=payload(), auth=("wrong", "wrong")).status_code, 401)

    def test_auth_disabled_fails_closed(self):
        self.assertEqual(client_for("", "").post(PATH, json=payload()).status_code, 503)

    def test_browser_origin_rejected(self):
        response = self.client.post(PATH, json=payload(), auth=AUTH, headers={"Origin": "https://example.invalid"})
        self.assertEqual(response.status_code, 403)

    def test_invalid_content_type_and_encoding(self):
        self.assertEqual(self.client.post(PATH, data="abc", auth=AUTH).status_code, 415)
        self.assertEqual(self.client.post(PATH, json=payload(), auth=AUTH, headers={"Content-Encoding": "gzip"}).status_code, 415)

    def test_payload_size(self):
        response = self.client.post(PATH, content=b"x" * (MAX_BODY_BYTES + 1), headers={"Content-Type": "application/json"}, auth=AUTH)
        self.assertEqual(response.status_code, 413)

    def test_streamed_payload_size(self):
        def chunks():
            yield b"x" * MAX_BODY_BYTES
            yield b"x"
        response = self.client.post(PATH, content=chunks(), headers={"Content-Type": "application/json"}, auth=AUTH)
        self.assertEqual(response.status_code, 413)

    def test_invalid_payload(self):
        for data in [payload(period="unknown"), payload(keyword=""), payload(keyword="x" * 201), payload(html=17), payload(url="https://example.invalid")]:
            with self.subTest(data=data):
                self.assertEqual(self.client.post(PATH, json=data, auth=AUTH).status_code, 422)
        self.assertEqual(self.client.post(PATH, content="{", headers={"Content-Type": "application/json"}, auth=AUTH).status_code, 400)

    def test_unknown_layout_and_invalid_url(self):
        for html in ["<html><title>Access denied</title></html>", HTML.replace('href="/thr_res/', 'href="https://example.invalid/thr_res/'), HTML.replace('href="/thr_res/', 'href="javascript:/thr_res/')]:
            with self.subTest(html=html):
                self.assertEqual(self.client.post(PATH, json=payload(html=html), auth=AUTH).status_code, 422)


if __name__ == "__main__":
    unittest.main()
