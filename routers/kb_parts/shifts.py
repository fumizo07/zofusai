"""Per-person shift preferences. Only a client explicitly asked to refresh reads a profile."""
import json
import secrets
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, StrictBool
from sqlalchemy.orm import Session

from db import get_db
from models import KBPerson, KBSetting
from .diary_api import _require_csrf

router = APIRouter(prefix="/kb/api/shifts")
JST = timezone(timedelta(hours=9))


def shift_key(pid):
    return f"person_shift_v1:{pid}"


def _profile(p):
    return sha256(f"{p.created_at}|{p.url or ''}".encode()).hexdigest()


def _state(p, row):
    state = json.loads(row.value) if row and row.value else {}
    if state.get("profile") != _profile(p):
        return {"id": p.id, "enabled": False}
    return {"id": p.id, "enabled": True, "url": p.url or "",
            "revision": state["revision"], "checked": state.get("checked"),
            "week": state.get("week"), "attempt": state.get("attempt"),
            "start": state.get("start"), "end": state.get("end")}


@router.get("")
def shifts(response: Response, ids: str = Query(..., max_length=2000), db: Session = Depends(get_db)):
    response.headers["Cache-Control"] = "no-store"
    parts = ids.split(",")
    if len(parts) > 100 or any(not x.isascii() or not x.isdigit() or not 0 < int(x) <= 2147483647 for x in parts):
        raise HTTPException(400)
    people = db.query(KBPerson).filter(KBPerson.id.in_([int(x) for x in parts])).all()
    keys = [shift_key(p.id) for p in people]
    rows = {r.key: r for r in db.query(KBSetting).filter(KBSetting.key.in_(keys))}
    return [_state(p, rows.get(shift_key(p.id))) for p in people]


class Shift(BaseModel):
    start: str
    end: str


class Change(BaseModel):
    missing: Optional[Literal["S01", "S02"]] = None
    week: Optional[list[Shift]] = None
    empty: StrictBool = False
    enabled: Optional[StrictBool] = None
    revision: Optional[str] = None
    start: Optional[str] = None
    end: Optional[str] = None


@router.post("/{pid}")
def update_shift(pid: int, change: Change, request: Request, response: Response, db: Session = Depends(get_db)):
    response.headers["Cache-Control"] = "no-store"
    if _require_csrf(request) or request.headers.get("origin", "").rstrip("/") != str(request.base_url).rstrip("/"):
        raise HTTPException(403)
    if not 0 < pid <= 2147483647:
        raise HTTPException(400)
    p = db.query(KBPerson).filter(KBPerson.id == pid).with_for_update().first()
    if not p:
        raise HTTPException(404)
    key = shift_key(pid)
    row = db.query(KBSetting).filter(KBSetting.key == key).first()
    old = _state(p, row)
    if change.missing is not None:
        if (change.enabled is not None or change.week is not None or change.empty
                or change.start is not None or change.end is not None):
            raise HTTPException(422)
        if not old["enabled"] or change.revision != old["revision"]:
            raise HTTPException(409)
        # Preserve the last confirmed schedule and its timestamp, including an empty week.
        value = json.loads(row.value)
        value["attempt"] = {"code": change.missing, "at": datetime.now(JST).isoformat(timespec="seconds")}
    elif change.enabled is not None:
        if change.enabled == old["enabled"]:
            return old
        if not change.enabled:
            db.delete(row)
            db.commit()
            return {"id": pid, "enabled": False}
        value = {"profile": _profile(p)}
    else:
        # Reject stale fetches after opt-out, profile edits or another device update.
        if not old["enabled"] or change.revision != old["revision"]:
            raise HTTPException(409)
        now = datetime.now(JST)
        today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        weekly = change.week is not None
        slots = change.week if weekly else [change]
        if (len(slots) > 64 or change.empty != (not slots)
                or (weekly and (change.start or change.end))):
            raise HTTPException(422)
        times = set()
        for slot in slots:
            try:
                start, end = [datetime.strptime(x, "%Y-%m-%dT%H:%M").replace(tzinfo=JST)
                              for x in (slot.start, slot.end)]
            except (TypeError, ValueError):
                raise HTTPException(422)
            if not start < end <= start + timedelta(days=1):
                raise HTTPException(422)
            # Keep today's completed shifts and overnight work still in progress.
            if weekly:
                if (start < today and end <= now) or start >= today + timedelta(days=7):
                    raise HTTPException(422)
            elif not now < start < now + timedelta(days=93):
                raise HTTPException(422)
            times.add((start, end))
        value = {"profile": _profile(p), "checked": now.isoformat(timespec="seconds")}
        items = [{"start": a.isoformat(timespec="minutes"), "end": b.isoformat(timespec="minutes")}
                 for a, b in sorted(times)]
        if weekly:
            value["week"] = items
        if items:
            # Old clients still receive one interval.
            value.update(next((i for i in items if datetime.fromisoformat(i["end"]) > now), items[-1]))
    value["revision"] = secrets.token_hex(16)
    if not row:
        row = KBSetting(key=key)
        db.add(row)
    row.value = json.dumps(value)
    result = _state(p, row)
    db.commit()
    return result
