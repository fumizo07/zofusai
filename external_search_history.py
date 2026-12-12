"""Shared external-search history; no external-site access."""
from datetime import datetime
from typing import List
from sqlalchemy import desc
from sqlalchemy.orm import Session
from constants import AREA_OPTIONS, PERIOD_OPTIONS, BOARD_CATEGORY_OPTIONS, get_board_options_for_category
from db import SessionLocal
from models import ExternalSearchHistory

def _history_key(area: str, period: str, board_category: str, board_id: str, keyword: str) -> str:
    return f"{area}|{period}|{board_category}|{board_id}|{keyword}"


def _touch_external_history(
    db: Session,
    area: str,
    period: str,
    board_category: str,
    board_id: str,
    keyword: str,
    *,
    raise_on_error: bool = False,
) -> None:
    """
    no_log=0 のときだけ呼ぶ
    - 同じ条件なら 1件に集約し、last_seen_at と hit_count を更新
    """
    key = _history_key(area, period, board_category, board_id, keyword)
    now = datetime.utcnow()

    row = db.query(ExternalSearchHistory).filter(ExternalSearchHistory.key == key).one_or_none()
    if row:
        row.last_seen_at = now
        row.hit_count = (row.hit_count or 0) + 1
    else:
        row = ExternalSearchHistory(
            key=key,
            area=area,
            period=period,
            board_category=board_category,
            board_id=board_id,
            keyword=keyword,
            created_at=now,
            last_seen_at=now,
            hit_count=1,
        )
        db.add(row)

    try:
        db.flush()  # ★ここが肝：commitせずにDBへ反映（同一Tx内でID確定など）

        # 保存上限（100件）を超えた分を古い順に削除（新しい順に並べて101件目以降）
        old_ids = [
            rid
            for (rid,) in (
                db.query(ExternalSearchHistory.id)
                .order_by(desc(ExternalSearchHistory.last_seen_at))
                .offset(100)
                .all()
            )
        ]
        if old_ids:
            db.query(ExternalSearchHistory).filter(
                ExternalSearchHistory.id.in_(old_ids)
            ).delete(synchronize_session=False)

        db.commit()  # ★commitはここ1回だけ
    except Exception:
        db.rollback()
        if raise_on_error:
            raise


def _build_recent_external_searches(db: Session, limit: int = 15) -> List[dict]:
    rows = (
        db.query(ExternalSearchHistory)
        .order_by(desc(ExternalSearchHistory.last_seen_at))
        .limit(limit)
        .all()
    )

    out: List[dict] = []
    for r in rows:
        area = r.area or ""
        period = r.period or ""
        board_category = r.board_category or ""
        board_id = r.board_id or ""
        keyword = r.keyword or ""

        area_label = next((a["label"] for a in AREA_OPTIONS if a["code"] == area), area)
        period_label = next((p["label"] for p in PERIOD_OPTIONS if p["id"] == period), period)

        if board_category:
            board_category_label = next(
                (c["label"] for c in BOARD_CATEGORY_OPTIONS if c["id"] == board_category),
                board_category,
            )
        else:
            board_category_label = "（カテゴリ指定なし）"

        board_label = ""
        if board_category and board_id:
            for b in get_board_options_for_category(board_category):
                if b["id"] == board_id:
                    board_label = b["label"]
                    break

        out.append(
            {
                "key": r.key,
                "area": area,
                "area_label": area_label,
                "period": period,
                "period_label": period_label,
                "board_category": board_category,
                "board_category_label": board_category_label,
                "board_id": board_id,
                "board_label": board_label,
                "keyword": keyword,
            }
        )
    return out

def record_device_search_history(area: str, period: str, category: str, board: str, keyword: str) -> dict:
    # Open a session in the same worker that uses it. Never store HTML or results.
    with SessionLocal() as db:
        _touch_external_history(db, area, period, category, board, keyword, raise_on_error=True)
        try:
            recent = _build_recent_external_searches(db, limit=30)
        except Exception:
            # The history commit already succeeded. Do not retry it.
            recent = None
        return {"history_saved": True, "history": recent}
