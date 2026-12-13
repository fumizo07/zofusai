"""Pure thread post extraction shared with the existing scraper."""
import re
from dataclasses import dataclass, asdict
from typing import List, Optional
from urllib.parse import urlsplit
from bs4 import BeautifulSoup

@dataclass
class ScrapedPost:
    post_no: Optional[int]
    posted_at: Optional[str]
    body: str
    anchors: List[int]


anchor_pattern = re.compile(r">>(\d+)")

def extract_anchors(text: str) -> List[int]:
    """本文中の >>123 のようなアンカーを整数リストで返す。"""
    nums = [int(match.group(1)) for match in anchor_pattern.finditer(text)]
    return sorted(set(nums))


def parse_int_from_text(text: str) -> Optional[int]:
    """'#55' や 'res55_block' のような文字列から整数を取り出す。"""
    match = re.search(r"(\d+)", text or "")
    if not match:
        return None
    try:
        return int(match.group(1))
    except ValueError:
        return None


def _parse_post_no_candidate(value: Optional[str]) -> Optional[int]:
    """レス番号候補から、無関係な数字を避けながら番号を取り出す。"""
    value = (value or "").strip()
    if not value:
        return None

    patterns = (
        r"(?:^|[#_\-/])(?:res|rrid|no)?[=_-]?(\d+)(?:$|[_\-/])",
        r"(?:rrid|resno|res_no|post_no|data-no)[=/=_-]?(\d+)",
        r"^#?\s*(\d+)\s*$",
    )
    for pattern in patterns:
        match = re.search(pattern, value, re.IGNORECASE)
        if match:
            try:
                return int(match.group(1))
            except (TypeError, ValueError):
                continue
    return None


def _extract_post_no(element) -> Optional[int]:
    """HTML表現の揺れを考慮してレス番号を取得する。"""
    selectors = (
        "span.resnumb a",
        "span.resnumb",
        "a.resnumb",
        "[data-res-no]",
        "[data-resno]",
        "[data-post-no]",
        "[data-no]",
    )

    for selector in selectors:
        node = element.select_one(selector)
        if not node:
            continue

        for attr in ("data-res-no", "data-resno", "data-post-no", "data-no", "id", "href"):
            post_no = _parse_post_no_candidate(node.get(attr))
            if post_no is not None:
                return post_no

        post_no = _parse_post_no_candidate(node.get_text(" ", strip=True))
        if post_no is not None:
            return post_no

    for attr in ("data-res-no", "data-resno", "data-post-no", "data-no", "id"):
        post_no = _parse_post_no_candidate(element.get(attr))
        if post_no is not None:
            return post_no

    for link in element.select("a[href]"):
        href = link.get("href") or ""
        match = re.search(r"(?:^|/)rrid=(\d+)(?:/|$)", href)
        if match:
            try:
                return int(match.group(1))
            except ValueError:
                pass
    return None


def _looks_like_response_container(tag) -> bool:
    if not getattr(tag, "name", None):
        return False
    if tag.name in ("article", "li"):
        return True

    tag_id = (tag.get("id") or "").lower()
    classes = " ".join(tag.get("class") or []).lower()
    marker = f"{tag_id} {classes}"
    return any(word in marker for word in ("res_block", "res_list_article", "article", "response"))


def _select_response_elements(soup: BeautifulSoup):
    """既知セレクタに加え、本文要素から親レス要素を逆引きする。"""
    selectors = (
        "dl#res_list div.article.res_list_article",
        "ul#res_list li.res_block",
        "#res_list div.res_list_article",
        "#res_list article.res_list_article",
        "#res_list li.res_block",
    )
    for selector in selectors:
        elements = soup.select(selector)
        if elements:
            return elements

    fallback = []
    seen = set()
    for body in soup.select("div.resbody, [itemprop='commentText'], dd.body"):
        container = None
        for parent in body.parents:
            if getattr(parent, "name", None) in ("body", "html"):
                break
            if _looks_like_response_container(parent):
                container = parent
                break
        if container is None:
            container = body.parent or body

        marker = id(container)
        if marker not in seen:
            seen.add(marker)
            fallback.append(container)
    return fallback


def _find_body_tag(element):
    classes = element.get("class") or []
    if element.name == "div" and "resbody" in classes:
        return element
    if element.get("itemprop") == "commentText":
        return element
    if element.name == "dd" and "body" in classes:
        nested = element.select_one("div.resbody, [itemprop='commentText']")
        return nested or element

    for selector in (
        "dd.body > div.resbody",
        "div.resbody",
        "[itemprop='commentText']",
        "dd.body",
    ):
        body_tag = element.select_one(selector)
        if body_tag is not None:
            return body_tag
    return None


def _parse_posts_from_soup(soup: BeautifulSoup) -> List[ScrapedPost]:
    posts: List[ScrapedPost] = []
    for element in _select_response_elements(soup):
        post_no = _extract_post_no(element)

        time_tag = element.select_one("span[itemprop='commentTime']")
        if time_tag is None:
            time_tag = element.select_one("time")
        if time_tag is None:
            time_tag = element.select_one(".resdate, .res_date")
        posted_at = time_tag.get_text(" ", strip=True) if time_tag else None

        body_tag = _find_body_tag(element)
        if body_tag is None:
            continue

        raw_text = body_tag.get_text(separator="\n", strip=True)
        lines = [line.strip() for line in raw_text.splitlines()]
        body_text = "\n".join(line for line in lines if line)
        if not body_text:
            continue

        posts.append(
            ScrapedPost(
                post_no=post_no,
                posted_at=posted_at,
                body=body_text,
                anchors=extract_anchors(body_text),
            )
        )
    return posts



_THREAD_PATH = re.compile(
    r"/(?:thr_res|thr_res_show)/(?:acode=[0-9]{1,12}/)?"
    r"(?:ctgid=[0-9]{1,12}/)?(?:bid=[0-9]{1,12}/)?"
    r"tid=[0-9]{1,20}/(?:ttgid=[0-9]{1,20}/)?"
    r"(?:p=1/|p=(?:[2-9]|1[0-9]|20)/(?:tp=[0-9]{1,12}/)?)?"
)
MAX_PAGE_POSTS = 500
MAX_INTEGER = 2147483647


def validate_device_thread_url(value: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 512:
        raise ValueError("Invalid thread URL")
    if any(c.isspace() or ord(c) < 32 or ord(c) == 127 or c == "\\" for c in value):
        raise ValueError("Invalid thread URL")
    try:
        url = urlsplit(value)
    except ValueError:
        raise ValueError("Invalid thread URL") from None
    if (url.scheme != "https" or url.netloc not in {"bakusai.com", "www.bakusai.com"}
        or "?" in value or "#" in value or not _THREAD_PATH.fullmatch(url.path)):
        raise ValueError("Invalid thread URL")
    return value


def _find_next_page_link(soup: BeautifulSoup, source_url: str) -> Optional[str]:
    """Return only an observed, validated same-thread next-page link.

    No URL resolution of arbitrary relative paths, canonical-ID guessing,
    external requests, or claim of completeness when no link is found.
    """
    current = re.search(r"/p=([0-9]+)/(?:tp=([0-9]{1,12})/)?$", source_url)
    if current is None:
        return None
    page = int(current.group(1))
    if page >= 20:
        return None
    tp = current.group(2)
    expected = source_url[:current.start()] + f"/p={page + 1}/"
    target = urlsplit(expected)
    # Only observed exact absolute or root-relative links are considered.
    # tp is opaque: preserve the actual numeric suffix, never invent it.
    # Once present, it must remain unchanged in subsequent links.
    suffix = re.escape(f"tp={tp}/") if tp is not None else r"(?:tp=[0-9]{1,12}/)?"
    absolute_patterns = [re.escape(expected) + suffix]
    relative_patterns = [re.escape(target.path) + suffix]
    # The observed pagination family omits ttgid and supplies tp.
    # Later transitions require a canonical thr_res source with ttgid
    # and no tp; the first transition retains its existing rules.
    # Compare literal hrefs only. Do not request or guess URLs.
    if tp is None:
        route = r"(?:thr_res|thr_res_show)" if page == 1 else "thr_res"
        canonical_id = r"(?:ttgid=[0-9]{1,20}/)?" if page == 1 else r"ttgid=[0-9]{1,20}/"
        source_match = re.fullmatch(
            r"/" + route + r"/"
            r"(acode=[0-9]{1,12}/ctgid=[0-9]{1,12}/bid=[0-9]{1,12}/tid=[0-9]{1,20}/)"
            + canonical_id + f"p={page}/",
            urlsplit(source_url).path,
        )
        if source_match:
            alias_path = "/thr_res/" + source_match.group(1) + f"p={page + 1}/"
            if alias_path != target.path:
                alias_suffix = r"tp=[0-9]{1,12}/"
                relative_patterns.append(re.escape(alias_path) + alias_suffix)
                absolute_patterns.append(
                    re.escape(f"{target.scheme}://{target.netloc}{alias_path}") + alias_suffix
                )
    absolute = re.compile("(?:" + "|".join(absolute_patterns) + ")")
    relative = re.compile("(?:" + "|".join(relative_patterns) + ")")
    candidates = set()
    for node in soup.select("a[href], link[rel='next'][href]"):
        href = node.get("href")
        if not isinstance(href, str) or len(href) > 512:
            continue
        if absolute.fullmatch(href):
            candidate = href
        elif relative.fullmatch(href):
            candidate = f"{target.scheme}://{target.netloc}{href}"
        else:
            continue
        try:
            validate_device_thread_url(candidate)
        except ValueError:
            continue
        candidates.add(candidate)
        # Distinct eligible URLs are ambiguous; do not choose by order.
        if len(candidates) > 1:
            return None
    return next(iter(candidates), None)


def parse_device_thread_page(html: str, source_url: str) -> dict:
    """Parse ONE supplied page only. URL validation is not proof of provenance."""
    source_url = validate_device_thread_url(source_url)
    if not isinstance(html, str) or not html.strip() or "\x00" in html or any(
        0xD800 <= ord(c) <= 0xDFFF for c in html
    ):
        raise ValueError("Invalid thread HTML")
    try:
        soup = BeautifulSoup(html, "html.parser")
        posts = _parse_posts_from_soup(soup)
    except (ValueError, TypeError, AttributeError, RecursionError, OverflowError):
        raise ValueError("Invalid thread markup") from None
    if not posts or len(posts) > MAX_PAGE_POSTS:
        raise ValueError("Unrecognized thread response or excessive posts")
    for post in posts:
        if post.post_no is not None and not 1 <= post.post_no <= MAX_INTEGER:
            raise ValueError("Invalid post number")
        if len(post.body) > 20000 or (post.posted_at is not None and len(post.posted_at) > 200):
            raise ValueError("Invalid post text length")
        if len(post.anchors) > 1000 or any(not 0 <= n <= MAX_INTEGER for n in post.anchors):
            raise ValueError("Invalid anchor number")
    title = ""
    if soup.title and soup.title.string:
        title = soup.title.string.strip()
    if not title:
        h1 = soup.find("h1")
        if h1:
            title = h1.get_text(strip=True)
    if len(title) > 2000:
        raise ValueError("Invalid title length")
    return {"source_url": source_url, "title": title, "posts": [asdict(post) for post in posts],
            "next_page_url": _find_next_page_link(soup, source_url)}
