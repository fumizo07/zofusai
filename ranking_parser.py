"""Pure ranking extraction shared with the existing Web implementation."""
import logging
import re
from dataclasses import dataclass, asdict
from datetime import timedelta
from typing import List, Optional
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
from bs4.element import Tag

# ランキングページ URL テンプレート
RANKING_URL_TEMPLATE = "https://bakusai.com/thr_tl/acode={acode}/ctgid={ctgid}/bid={bid}/"

# キャッシュ有効期限
CACHE_TTL = timedelta(minutes=30)


@dataclass
class RankingItem:
    name: str
    url: str


@dataclass
class BoardRanking:
    osusume: List[RankingItem]
    sogo: List[RankingItem]
    kyujo: List[RankingItem]
    error: Optional[str] = None


def _parse_ranking_links(soup: BeautifulSoup, src_url: str) -> BoardRanking:
    """
    「おすすめ / 総合アクセス / 急上昇」の各ランキングを抽出する。
    """

    # ランキングDL（クラス名は色々付いているので brdRanking を目印にする）
    dl = soup.select_one("dl.brdRanking")
    if not dl:
        raise ValueError("ランキング <dl class='brdRanking'> が見つかりませんでした。")

    tabs = dl.select("div.thr_rankingTab")
    if len(tabs) < 1:
        raise ValueError("ランキングタブ本体 div.thr_rankingTab が見つかりませんでした。")

    tab_osusume = tabs[0] if len(tabs) >= 1 else None
    tab_sogo = tabs[1] if len(tabs) >= 2 else None
    tab_kyujo = tabs[2] if len(tabs) >= 3 else None

    def collect_links(tab: Optional[Tag]) -> List[Tag]:
        if not tab:
            return []
        links: List[Tag] = []
        for a in tab.select("dd > a"):
            text = a.get_text(" ", strip=True)
            if not text:
                continue
            # ランキング行は「閲覧数」「レス数」を含む（仕様変更で外れたらここを緩める）
            if "閲覧数" in text and "レス数" in text:
                links.append(a)
        return links

    def to_items(links: List[Tag]) -> List[RankingItem]:
        items: List[RankingItem] = []
        for a in links[:5]:  # 上位5件だけ表示
            text = a.get_text(" ", strip=True)

            # 新HTMLは .rank_title に店名が入っているのでそれを最優先
            title_el = a.select_one(".rank_title")
            if title_el:
                name = title_el.get_text(" ", strip=True)
            else:
                # フォールバック：従来のテキスト解析
                m = re.search(r"\d+\s+(.+?)\s+閲覧数", text)
                if m:
                    name = m.group(1)
                else:
                    name = text
                    idx = name.find("閲覧数")
                    if idx != -1:
                        name = name[:idx].strip()

            href = a.get("href") or ""
            if href and not href.startswith("http"):
                href = "https://bakusai.com" + href
            if not href:
                href = src_url

            items.append(RankingItem(name=name, url=href))
        return items

    osusume_links = collect_links(tab_osusume)
    sogo_links = collect_links(tab_sogo)
    kyujo_links = collect_links(tab_kyujo)

    osusume_items = to_items(osusume_links)
    sogo_items = to_items(sogo_links)
    kyujo_items = to_items(kyujo_links)

    logging.info(
        "爆サイランキング解析: osusume_links=%d, sogo_links=%d, kyujo_links=%d",
        len(osusume_links),
        len(sogo_links),
        len(kyujo_links),
    )

    return BoardRanking(
        osusume=osusume_items,
        sogo=sogo_items,
        kyujo=kyujo_items,
        error=None,
    )


def _valid_thread_url(value: str) -> bool:
    try:
        url = urlsplit(value)
        return (
            url.scheme == "https"
            and url.netloc.lower() in {"bakusai.com", "www.bakusai.com"}
            and url.path.startswith("/thr_res/")
            and not any(c.isspace() or c == "\\" for c in value)
        )
    except ValueError:
        return False


def parse_device_ranking_html(html: str, src_url: str) -> dict:
    """Recognize the three-tab layout and return validated data, never dummy rows."""
    if not isinstance(html, str) or not html.strip() or "\x00" in html or any(
        0xD800 <= ord(c) <= 0xDFFF for c in html
    ):
        raise ValueError("Invalid ranking HTML")
    soup = BeautifulSoup(html, "html.parser")
    dl = soup.select_one("dl.brdRanking")
    if not dl or len(dl.select("div.thr_rankingTab")) != 3:
        raise ValueError("Unrecognized ranking layout")
    ranking = _parse_ranking_links(soup, src_url)
    groups = (ranking.osusume, ranking.sogo, ranking.kyujo)
    # Empty individual tabs are possible, but an entirely empty response
    # cannot yet be distinguished reliably from an unsupported layout.
    if not any(groups):
        raise ValueError("Unrecognized empty ranking")
    if any(
        not item.name.strip() or len(item.name) > 2000
        or len(item.url) > 8192 or not _valid_thread_url(item.url)
        for group in groups for item in group
    ):
        raise ValueError("Invalid ranking row")
    return {
        "osusume": [asdict(item) for item in ranking.osusume],
        "sogo": [asdict(item) for item in ranking.sogo],
        "kyujo": [asdict(item) for item in ranking.kyujo],
    }
