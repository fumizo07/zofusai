# ranking.py
import logging
from datetime import datetime
from typing import Optional, Dict, Tuple

import requests
from bs4 import BeautifulSoup

from ranking_parser import (
    RANKING_URL_TEMPLATE, CACHE_TTL, RankingItem, BoardRanking, _parse_ranking_links,
)

# 板ごとのキャッシュ
_cache: Dict[Tuple[str, str, str], BoardRanking] = {}
_cache_time: Dict[Tuple[str, str, str], datetime] = {}


def _fetch_from_web(acode: str, ctgid: str, bid: str) -> BoardRanking:
    """
    ページにアクセスしてランキングを取得。
    失敗した場合はダミーデータ＋errorメッセージ付きで返す。
    """
    src_url = RANKING_URL_TEMPLATE.format(acode=acode, ctgid=ctgid, bid=bid)

    try:
        headers = {
            # 適当なブラウザっぽい UA を付けておく（403 対策）
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0 Safari/537.36"
            )
        }
        resp = requests.get(src_url, headers=headers, timeout=10)
        resp.raise_for_status()

        soup = BeautifulSoup(resp.text, "html.parser")
        ranking = _parse_ranking_links(soup, src_url)
        return ranking

    except Exception as e:
        logging.exception("爆サイランキング取得でエラーが発生しました。")

        # ここで返すダミーは「サイトが落ちてる or 仕様変更」のときの保険
        dummy = BoardRanking(
            osusume=[
                RankingItem("ダミー店 おすすめ1", src_url),
                RankingItem("ダミー店 おすすめ2", src_url),
            ],
            sogo=[
                RankingItem("ダミー店 総合1", src_url),
                RankingItem("ダミー店 総合2", src_url),
            ],
            kyujo=[
                RankingItem("ダミー店 急上昇1", src_url),
                RankingItem("ダミー店 急上昇2", src_url),
            ],
            error=str(e),
        )
        return dummy


def get_board_ranking(acode: str, ctgid: str, bid: str) -> Optional[BoardRanking]:
    """
    板ごとのランキング取得用窓口。
    - (acode, ctgid, bid) が欠けている場合は None を返す
    - 初回アクセス時は必ずWebから取得
    - 2回目以降は CACHE_TTL の間キャッシュを返す
    """
    acode = (acode or "").strip()
    ctgid = (ctgid or "").strip()
    bid = (bid or "").strip()

    if not acode or not ctgid or not bid:
        return None

    key = (acode, ctgid, bid)
    now = datetime.utcnow()

    if key in _cache and key in _cache_time:
        if now - _cache_time[key] < CACHE_TTL:
            return _cache[key]

    ranking = _fetch_from_web(acode, ctgid, bid)
    _cache[key] = ranking
    _cache_time[key] = now
    return ranking
