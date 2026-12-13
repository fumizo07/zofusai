import unittest
from dataclasses import asdict
from bs4 import BeautifulSoup
from thread_post_parser import _parse_posts_from_soup, parse_device_thread_page, validate_device_thread_url

URL = "https://bakusai.com/thr_res/acode=7/ctgid=103/bid=5922/tid=123456/ttgid=42/p=1/"
HTML = """<html><head><title>架空スレッド</title></head><body><dl id="res_list">
<div class="article res_list_article"><span class="resnumb">#3</span>
<span itemprop="commentTime">2026/12/12 12:34</span><div class="resbody">架空の投稿<br>&gt;&gt;1 &gt;&gt;2 &gt;&gt;1</div></div>
<div class="article res_list_article"><span class="resnumb">#1</span><time>2026/12/12 11:00</time><div class="resbody">最初の投稿</div></div>
</dl></body></html>"""


class ThreadPostParserTests(unittest.TestCase):
    def test_shared_parser(self):
        result = parse_device_thread_page(HTML, URL)
        self.assertEqual(result["source_url"], URL)
        self.assertEqual(result["title"], "架空スレッド")
        self.assertEqual(result["posts"], [asdict(p) for p in _parse_posts_from_soup(BeautifulSoup(HTML, "html.parser"))])
        self.assertEqual(result["posts"][0], {"post_no":3,"posted_at":"2026/12/12 12:34","body":"架空の投稿\n>>1 >>2 >>1","anchors":[1,2]})
        self.assertEqual(result["posts"][1]["post_no"], 1)

    def test_fallback_and_unknown_fields(self):
        html = '<html><body><h1>架空</h1><article><div itemprop="commentText">本文 &lt;b&gt; &gt;&gt;8</div></article></body></html>'
        self.assertEqual(parse_device_thread_page(html, URL)["posts"][0], {"post_no":None,"posted_at":None,"body":"本文 <b> >>8","anchors":[8]})

    def test_valid_and_invalid_urls(self):
        for url in (URL, URL.replace("/p=1/","/p=20/"), URL.replace("/ttgid=42/p=1/","/"), URL.replace("thr_res/","thr_res_show/")):
            self.assertEqual(validate_device_thread_url(url), url)
        for url in ("http://bakusai.com/thr_res/tid=1/", "https://evil.invalid/thr_res/tid=1/", "https://bakusai.com@evil.invalid/thr_res/tid=1/", "https://bakusai.com:443/thr_res/tid=1/", "https://bakusai.com/thr_res/tid=1/p=21/", "https://bakusai.com/thr_res/tid=1/../", "https://bakusai.com/thr_res/tid=1/?x=1", "https://bakusai.com/thr_res/tid=1/#x", "https://bakusai.com/thr_res/tid=1/?", "https://bakusai.com/thr_res/tid=1/\\x", None):
            with self.subTest(url=url):
                with self.assertRaises(ValueError):
                    validate_device_thread_url(url)

    def test_unknown_and_invalid_responses(self):
        for html in ("", "<html>Access denied</html>", None, "\x00", '<div class="resbody"></div>', HTML.replace("#3","#2147483648")):
            with self.subTest(html=html):
                with self.assertRaises(ValueError):
                    parse_device_thread_page(html, URL)

    def test_no_completion_claim(self):
        result = parse_device_thread_page(HTML, URL)
        self.assertEqual(set(result), {"source_url", "title", "posts", "next_page_url"})
        self.assertIsNone(result["next_page_url"])

    def test_only_observed_exact_next_page_link(self):
        from urllib.parse import urlsplit
        expected = URL.replace("/p=1/", "/p=2/")
        for link in (expected, urlsplit(expected).path):
            html = HTML + f'<a href="{link}">2</a>'
            self.assertEqual(parse_device_thread_page(html, URL)["next_page_url"], expected)
        for link in (
            expected.replace("tid=123456", "tid=123457"),
            expected.replace("ttgid=42", "ttgid=43"),
            expected.replace("bakusai.com", "www.bakusai.com"),
            expected.replace("bakusai.com", "evil.invalid"),
            expected.replace("/p=2/", "/p=3/"),
            expected + "?x=1", expected + "#x",
            "//bakusai.com" + urlsplit(expected).path,
            "../p=2/", expected.replace("https:", "http:"),
        ):
            with self.subTest(link=link):
                self.assertIsNone(parse_device_thread_page(HTML + f'<a href="{link}">2</a>', URL)["next_page_url"])
        last = URL.replace("/p=1/", "/p=20/")
        self.assertIsNone(parse_device_thread_page(HTML + f'<a href="{last.replace("/p=20/", "/p=21/")}">21</a>', last)["next_page_url"])
        self.assertIsNone(parse_device_thread_page(HTML, URL.replace("p=1/", ""))["next_page_url"])


    def test_tp_next_page_preserves_observed_value(self):
        from urllib.parse import urlsplit
        second = URL.replace("p=1/", "p=2/tp=7/")
        third = URL.replace("p=1/", "p=3/tp=7/")
        for link in (second, urlsplit(second).path):
            html = HTML + f'<a href="{link}">2</a>' * 3
            self.assertEqual(parse_device_thread_page(html, URL)["next_page_url"], second)
        self.assertEqual(validate_device_thread_url(second), second)
        self.assertEqual(parse_device_thread_page(HTML + f'<a href="{third}">3</a>', second)["next_page_url"], third)
        for invalid in (third.replace("tp=7", "tp=8"), third.replace("tp=7/", ""),
                        third.replace("tid=123456", "tid=123457"),
                        third.replace("ttgid=42", "ttgid=43"),
                        third.replace("bakusai.com", "www.bakusai.com"),
                        third + "?x=1", third + "#x", third + "rcp=1/",
                        third.replace("tp=7", "tp=abc"), third.replace("p=3", "p=4")):
            self.assertIsNone(parse_device_thread_page(HTML + f'<a href="{invalid}">next</a>', second)["next_page_url"])
        for invalid in (URL + "tp=7/", second + "rcp=1/", second.replace("tp=7", "tp=abc"),
                        second.replace("tp=7", "tp=1234567890123"), second.replace("p=2", "p=21")):
            with self.assertRaises(ValueError):
                validate_device_thread_url(invalid)
        # Repeated identical links are fine; distinct tp values are ambiguous.
        ambiguous = HTML + f'<a href="{second}">2</a><a href="{second.replace("tp=7", "tp=8")}">2</a>'
        self.assertIsNone(parse_device_thread_page(ambiguous, URL)["next_page_url"])
        last = second.replace("p=2", "p=20")
        self.assertIsNone(parse_device_thread_page(HTML + f'<a href="{last.replace("p=20", "p=21")}">21</a>', last)["next_page_url"])


    def test_initial_pagination_alias_preserves_primary_ids_and_literal_link(self):
        from urllib.parse import urlsplit
        primary = URL.replace("ttgid=42/", "").replace("p=1/", "")
        second = primary + "p=2/tp=7/"
        third = primary + "p=3/tp=7/"
        sources = (
            URL,
            URL.replace("ttgid=42/", "").replace("/thr_res/", "/thr_res_show/"),
            URL.replace("/thr_res/", "/thr_res_show/"),
        )
        for source in sources:
            for link in (second, urlsplit(second).path):
                with self.subTest(source=source, link=link):
                    result = parse_device_thread_page(HTML + f'<a href="{link}">next</a>' * 3, source)
                    self.assertEqual(result["source_url"], source)
                    self.assertEqual(result["next_page_url"], second)
            for invalid in (
                second.replace("acode=7/", "acode=8/"),
                second.replace("ctgid=103/", "ctgid=104/"),
                second.replace("bid=5922/", "bid=5923/"),
                second.replace("tid=123456/", "tid=123457/"),
                second.replace("bakusai.com", "www.bakusai.com"),
                second.replace("p=2/", "ttgid=43/p=2/"),
                second.replace("tp=7/", ""),
                second.replace("p=2/", "p=3/"),
                second + "?x=1", second + "#x", second + "rcp=1/",
                "//bakusai.com" + urlsplit(second).path,
            ):
                with self.subTest(source=source, invalid=invalid):
                    self.assertIsNone(parse_device_thread_page(HTML + f'<a href="{invalid}">next</a>', source)["next_page_url"])
            # Exact-base and alias candidates are still ambiguous.
            exact = source.replace("p=1/", "p=2/tp=7/")
            self.assertIsNone(parse_device_thread_page(
                HTML + f'<a href="{exact}">next</a><a href="{second}">next</a>', source
            )["next_page_url"])
        self.assertEqual(parse_device_thread_page(HTML + f'<a href="{third}">next</a>', second)["next_page_url"], third)
        self.assertIsNone(parse_device_thread_page(
            HTML + f'<a href="{third}">next</a>', URL.replace("p=1/", "p=2/tp=7/")
        )["next_page_url"])
        self.assertIsNone(parse_device_thread_page(
            HTML + '<a href="/thr_res/tid=123456/p=2/tp=7/">next</a>',
            "https://bakusai.com/thr_res/tid=123456/ttgid=42/p=1/"
        )["next_page_url"])


    def test_recurring_canonical_page_aliases_through_page_limit(self):
        from urllib.parse import urlsplit
        primary = URL.replace("ttgid=42/", "").replace("p=1/", "")
        for page in range(2, 20):
            source = primary + f"ttgid=42/p={page}/"
            next_url = primary + f"p={page + 1}/tp=7/"
            path = urlsplit(next_url).path
            with self.subTest(page=page):
                for link in (next_url, path):
                    result = parse_device_thread_page(HTML + f'<a href="{link}">next</a>' * 3, source)
                    self.assertEqual(result["source_url"], source)
                    self.assertEqual(result["next_page_url"], next_url)
                for bad in (
                    next_url.replace("acode=7/", "acode=8/"),
                    next_url.replace("ctgid=103/", "ctgid=104/"),
                    next_url.replace("bid=5922/", "bid=5923/"),
                    next_url.replace("tid=123456/", "tid=123457/"),
                    next_url.replace("bakusai.com", "www.bakusai.com"),
                    next_url.replace("tp=7/", ""),
                    next_url.replace(f"p={page + 1}/", f"ttgid=43/p={page + 1}/"),
                    next_url.replace(f"p={page + 1}/", f"p={page}/"),
                    next_url + "?x=1", next_url + "#x", next_url + "rcp=1/",
                    "//bakusai.com" + path,
                ):
                    self.assertIsNone(parse_device_thread_page(
                        HTML + f'<a href="{bad}">next</a>', source
                    )["next_page_url"])
                for wrong_source in (source.replace("/thr_res/", "/thr_res_show/"), source + "tp=7/"):
                    self.assertIsNone(parse_device_thread_page(
                        HTML + f'<a href="{path}">next</a>', wrong_source
                    )["next_page_url"])
                exact = primary + f"ttgid=42/p={page + 1}/"
                self.assertIsNone(parse_device_thread_page(
                    HTML + f'<a href="{exact}">next</a><a href="{path}">next</a>', source
                )["next_page_url"])
        last = primary + "ttgid=42/p=20/"
        self.assertIsNone(parse_device_thread_page(
            HTML + f'<a href="{primary}p=21/tp=7/">next</a>', last
        )["next_page_url"])
