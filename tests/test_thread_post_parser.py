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
        self.assertEqual(set(parse_device_thread_page(HTML, URL)), {"source_url", "title", "posts"})
