import unittest

from bs4 import BeautifulSoup
from ranking_parser import _parse_ranking_links, parse_device_ranking_html, CACHE_TTL

URL = "https://bakusai.com/thr_tl/acode=7/ctgid=103/bid=5922/"


def ranking_html(counts=(7, 2, 1), href="/thr_res/id=100/"):
    tabs = []
    for group, count in enumerate(counts):
        entries = "".join(
            f'<dd><a href="{href}"><span class="rank_title">架空{group}-{i}</span> 閲覧数 10 レス数 2</a></dd>'
            for i in range(count)
        )
        tabs.append(f'<div class="thr_rankingTab">{entries}</div>')
    return '<html><body><dl class="brdRanking">' + "".join(tabs) + '</dl></body></html>'


class RankingParserTests(unittest.TestCase):
    def test_shared_parser_three_groups_and_top_five(self):
        html = ranking_html()
        legacy = _parse_ranking_links(BeautifulSoup(html, "html.parser"), URL)
        result = parse_device_ranking_html(html, URL)
        self.assertEqual([len(result[k]) for k in ("osusume", "sogo", "kyujo")], [5, 2, 1])
        self.assertEqual(result["osusume"][0], {"name":"架空0-0","url":"https://bakusai.com/thr_res/id=100/"})
        self.assertEqual([i.name for i in legacy.osusume], [i["name"] for i in result["osusume"]])
        self.assertEqual(CACHE_TTL.total_seconds(), 1800)

    def test_legacy_fallback_and_individual_empty_tab(self):
        html = ranking_html((1,0,0)).replace('<span class="rank_title">架空0-0</span>', '1 架空旧形式')
        result = parse_device_ranking_html(html, URL)
        self.assertEqual(result["osusume"][0]["name"], "架空旧形式")
        self.assertEqual(result["sogo"], [])
        self.assertEqual(result["kyujo"], [])

    def test_unknown_empty_and_malformed_layouts(self):
        for html in ("", "<html>Access denied</html>", ranking_html((0,0,0)), ranking_html((1,)), None, "\x00"):
            with self.subTest(html=html):
                with self.assertRaises(ValueError):
                    parse_device_ranking_html(html, URL)

    def test_invalid_thread_links_are_not_rendered(self):
        for href in ("", "https://other.invalid/thr_res/id=1/", "http://bakusai.com/thr_res/id=1/", "javascript:alert(1)", "/thr_tl/id=1/", "https://bakusai.com@other.invalid/thr_res/id=1/"):
            with self.subTest(href=href):
                with self.assertRaises(ValueError):
                    parse_device_ranking_html(ranking_html(href=href), URL)


if __name__ == "__main__":
    unittest.main()
