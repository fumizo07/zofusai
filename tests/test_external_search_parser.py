import unittest
from datetime import datetime
from html import escape
from unittest.mock import patch

from external_search_parser import parse_external_search_html


def row(title, href, timestamp):
    return (
        '<article><a href="' + escape(href, quote=True) + '">'
        + escape(title) + '</a><span>最新レス投稿日時 ' + escape(timestamp)
        + '</span></article>'
    )


class ExternalSearchParserTests(unittest.TestCase):
    def test_normalization_order_and_first_duplicate(self):
        html = (
            row("架空テストＡ", "/thr_res/id=100/", "2026/12/10 12:00")
            + row("架空てすとＢ", "//bakusai.com/thr_res/id=200/", "2026/12/11 12:00")
            + row("架空テスト重複", "https://bakusai.com/thr_res/id=100/", "2026/12/11 13:00")
            + row("無関係", "/thr_res/id=300/", "2026/12/11 14:00")
        )
        self.assertEqual(
            parse_external_search_html(html, "テスト"),
            [
                {"title": "架空てすとＢ", "url": "https://bakusai.com/thr_res/id=200/", "last_post_at_str": "2026-12-11 12:00"},
                {"title": "架空テストＡ", "url": "https://bakusai.com/thr_res/id=100/", "last_post_at_str": "2026-12-10 12:00"},
            ],
        )

    def test_period_boundary_is_inclusive(self):
        html = (
            row("架空テスト旧", "/thr_res/id=1/", "2026/12/10 11:59")
            + row("架空テスト境界", "/thr_res/id=2/", "2026/12/10 12:00")
            + row("架空テスト新", "/thr_res/id=3/", "2026/12/10 12:01")
        )
        result = parse_external_search_html(html, "テスト", datetime(2026, 12, 10, 12))
        self.assertEqual([r["title"] for r in result], ["架空テスト新", "架空テスト境界"])

    def test_invalid_dates_and_missing_links(self):
        html = (
            row("架空テスト不正日", "/thr_res/id=1/", "2026/02/31 12:00")
            + row("架空テスト別リンク", "/other/", "2026/12/11 12:00")
            + row("", "/thr_res/id=2/", "2026/12/11 12:00")
            + "<span>最新レス投稿日時 不明</span>"
        )
        self.assertEqual(parse_external_search_html("<html><body>" + html + "</body></html>", "テスト"), [])

    def test_empty_and_nonmatching_html_preserve_current_behavior(self):
        for html in ("", "<p>架空の検索結果なし</p>", "<p>unsupported layout</p>"):
            with self.subTest(html=html):
                self.assertEqual(parse_external_search_html(html, "テスト"), [])

    def test_parser_does_not_open_network_connections(self):
        with patch("socket.create_connection", side_effect=AssertionError("Unexpected network")):
            result = parse_external_search_html(
                row("架空テスト", "/thr_res/id=1/", "2026/12/11 12:00"),
                "テスト",
            )
        self.assertEqual(len(result), 1)


if __name__ == "__main__":
    unittest.main()
