"""Offline parser for the existing external-search response format."""
from __future__ import annotations

import re
from datetime import datetime
from typing import Dict, List, Optional

from bs4 import BeautifulSoup
from utils import normalize_for_search


def parse_external_search_html(
    html: str,
    keyword: str,
    threshold: Optional[datetime] = None,
) -> List[dict]:
    """Parse already acquired HTML; no network, database, or clock access."""
    soup = BeautifulSoup(html, "html.parser")
    threads: List[dict] = []

    keyword_norm = normalize_for_search(keyword)

    for s in soup.find_all(string=re.compile("最新レス投稿日時")):
        text_s = str(s)
        match = re.search(r"(\d{4}/\d{2}/\d{2} \d{2}:\d{2})", text_s)
        if not match:
            continue
        try:
            dt = datetime.strptime(match.group(1), "%Y/%m/%d %H:%M")
        except ValueError:
            continue

        if threshold is not None and dt < threshold:
            continue

        parent = s.parent
        link = None
        while parent is not None and getattr(parent, "name", None) not in ("html", "body"):
            candidate = parent.find("a", href=True)
            if candidate and "/thr_res/" in (candidate.get("href", "") or ""):
                link = candidate
                break
            parent = parent.parent

        if not link:
            continue

        title = (link.get_text() or "").strip()
        if not title:
            continue

        title_norm = normalize_for_search(title)
        if keyword_norm not in title_norm:
            continue

        href = (link.get("href", "") or "").strip()
        if not href:
            continue

        if href.startswith("//"):
            full_url = "https:" + href
        elif href.startswith("/"):
            full_url = "https://bakusai.com" + href
        else:
            full_url = href

        threads.append(
            {
                "title": title,
                "url": full_url,
                "last_post_at_str": dt.strftime("%Y-%m-%d %H:%M"),
            }
        )

    unique_by_url: Dict[str, dict] = {}
    for thread in threads:
        if thread["url"] not in unique_by_url:
            unique_by_url[thread["url"]] = thread

    result = list(unique_by_url.values())
    result.sort(key=lambda x: x.get("last_post_at_str") or "", reverse=True)
    return result
