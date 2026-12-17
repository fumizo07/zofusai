"""Authenticated device search APIs. Only web-search records search history; no outbound requests."""
from __future__ import annotations

import base64
import binascii
import json
import secrets
import unicodedata
from datetime import datetime, timedelta
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Request
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse

from constants import (
    AREA_OPTIONS, AREA_BOARD_PREFIXES, BOARD_CATEGORY_OPTIONS, BOARD_MASTER,
    DEFAULT_AREA, DEFAULT_PERIOD, DEFAULT_BOARD_CATEGORY, DEFAULT_BOARD_ID_BY_CATEGORY,
    PERIOD_OPTIONS, get_period_days,
)
from external_search_parser import parse_external_search_html
from ranking_parser import RANKING_URL_TEMPLATE, CACHE_TTL, parse_device_ranking_html
from thread_post_parser import parse_device_thread_page
from device_thread_cache import (MAX_CACHE_BYTES, CacheCapacityError,
                                 validate_cache_read, validate_cache_write)

MAX_BODY_BYTES = 1024 * 1024
MAX_KEYWORD_LENGTH = 200
MAX_ROWS = 500
PERIOD_IDS = frozenset(p["id"] for p in PERIOD_OPTIONS)
JST = ZoneInfo("Asia/Tokyo")


def _valid_result_url(value: str) -> bool:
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


def _decode_payload(body: bytes):
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeError, ValueError, RecursionError):
        raise HTTPException(400, "Invalid JSON") from None


def _parse_payload(body: bytes) -> dict:
    return _parse_data(_decode_payload(body))


def _parse_data(data) -> dict:
    if not isinstance(data, dict) or set(data) != {"html", "keyword", "period"}:
        raise HTTPException(422, "Expected html, keyword and period")
    html, keyword, period = data["html"], data["keyword"], data["period"]
    if not isinstance(html, str) or not html.strip():
        raise HTTPException(422, "Missing HTML")
    if not isinstance(keyword, str) or not (1 <= len(keyword.strip()) <= MAX_KEYWORD_LENGTH):
        raise HTTPException(422, "Invalid keyword")
    if not isinstance(period, str) or period not in PERIOD_IDS:
        raise HTTPException(422, "Invalid period")
    if "\x00" in html or any(0xD800 <= ord(c) <= 0xDFFF for c in html):
        raise HTTPException(422, "Invalid HTML text")
    # The existing parser cannot establish a true zero-result page without a
    # recognized row. Fail closed for unknown layouts / error pages, rather
    # than silently presenting them as a successful empty result.
    rows = parse_external_search_html(html, "", None)
    if not rows:
        raise HTTPException(422, "Unrecognized search response")
    if len(rows) > MAX_ROWS:
        raise HTTPException(422, "Too many search results")
    if any(not _valid_result_url(row["url"]) for row in rows):
        raise HTTPException(422, "Invalid result URL")
    days = get_period_days(period)
    threshold = None if days is None else datetime.now(JST).replace(tzinfo=None) - timedelta(days=days)
    results = parse_external_search_html(html, keyword.strip(), threshold)
    return {"results": results}


def _validate_conditions(data) -> dict:
    if not isinstance(data, dict) or set(data) != {"area", "period", "category", "board", "keyword"}:
        raise HTTPException(422, "Expected search conditions")
    if not all(isinstance(value, str) for value in data.values()):
        raise HTTPException(422, "Invalid search conditions")
    area, period, category, board, keyword = (data[k] for k in ("area", "period", "category", "board", "keyword"))
    keyword = keyword.strip()
    if (period not in PERIOD_IDS or not (1 <= len(keyword) <= 80)
        or any(unicodedata.category(c) in {"Cc", "Cs"} for c in keyword)):
        raise HTTPException(422, "Invalid search conditions")
    _validate_board(area, category, board)
    return {"area": area, "period": period, "category": category, "board": board, "keyword": keyword}


def _validate_board(area, category, board) -> str:
    if (not all(isinstance(v, str) and v for v in (area, category, board))
        or not any(a["code"] == area for a in AREA_OPTIONS)
        or not any(c["id"] == category for c in BOARD_CATEGORY_OPTIONS)):
        raise HTTPException(422, "Invalid board conditions")
    selected = next((b for b in BOARD_MASTER.get(category, []) if b["id"] == board), None)
    if selected is None or (category != "122" and not any(
        selected["label"].startswith(p) for p in AREA_BOARD_PREFIXES.get(area, [])
    )):
        raise HTTPException(422, "Invalid region and board combination")
    return selected["label"]


def _parse_ranking_payload(body: bytes) -> dict:
    data = _decode_payload(body)
    if not isinstance(data, dict) or set(data) != {"html", "area", "category", "board"}:
        raise HTTPException(422, "Expected ranking HTML and board conditions")
    area, category, board = (data[k] for k in ("area", "category", "board"))
    label = _validate_board(area, category, board)
    src_url = RANKING_URL_TEMPLATE.format(acode=area, ctgid=category, bid=board)
    try:
        ranking = parse_device_ranking_html(data["html"], src_url)
    except ValueError:
        raise HTTPException(422, "Unrecognized or invalid ranking response") from None
    return {
        "area": area, "category": category, "board": board, "board_label": label,
        "source_url": src_url, "ranking": ranking, "cache_ttl_seconds": int(CACHE_TTL.total_seconds()),
    }


def create_device_search_router(username: str, password: str, record_history=None,
                                read_thread_cache=None, write_thread_cache=None, save_thread=None) -> APIRouter:
    router = APIRouter()

    def require_auth(request: Request) -> None:
        # Match the configured existing Basic credentials, but fail closed
        # even if the surrounding Web app has authentication disabled.
        if not username or not password:
            raise HTTPException(503, "Device API requires configured authentication")
        auth = request.headers.get("authorization", "")
        try:
            scheme, token = auth.split(" ", 1)
            if scheme.lower() != "basic":
                raise ValueError
            user, sep, pwd = base64.b64decode(token, validate=True).partition(b":")
            if not sep:
                raise ValueError
            user_ok = secrets.compare_digest(user, username.encode("utf-8"))
            pwd_ok = secrets.compare_digest(pwd, password.encode("utf-8"))
        except (ValueError, UnicodeError, binascii.Error):
            user_ok = pwd_ok = False
        if not (user_ok and pwd_ok):
            raise HTTPException(401, "Unauthorized", headers={"WWW-Authenticate": "Basic"})
    def require_native_auth(request: Request) -> None:
        require_auth(request)
        # Existing native API keeps its original browser-origin rejection.
        if "origin" in request.headers:
            raise HTTPException(403, "Browser origin is not permitted")

    def require_same_origin_preview(request: Request) -> None:
        require_auth(request)
        # Render may terminate TLS before forwarding to the app. Compare the
        # browser-controlled Origin with the actual request Host, not an
        # arbitrary client-supplied forwarded-host header.
        expected = f"https://{request.url.netloc}"
        if request.headers.get("origin") != expected:
            raise HTTPException(403, "Same HTTPS origin required")
        if request.headers.get("x-personal-search-preview") != "1":
            raise HTTPException(403, "Preview request header required")
        # Older WebViews may omit Fetch Metadata. If supplied, require same-origin.
        if request.headers.get("sec-fetch-site", "same-origin") != "same-origin":
            raise HTTPException(403, "Cross-origin preview is not permitted")

    @router.get("/api/device/v1/external-search/options")
    async def device_search_options(request: Request):
        require_native_auth(request)
        return JSONResponse({
            "areas": AREA_OPTIONS,
            "periods": PERIOD_OPTIONS,
            "categories": BOARD_CATEGORY_OPTIONS,
            "boards": BOARD_MASTER,
            "area_board_prefixes": AREA_BOARD_PREFIXES,
            "defaults": {
                "area": DEFAULT_AREA,
                "period": DEFAULT_PERIOD,
                "category": DEFAULT_BOARD_CATEGORY,
                "board_by_category": DEFAULT_BOARD_ID_BY_CATEGORY,
            },
        }, headers={"Cache-Control": "no-store"})

    async def read_body(request: Request, max_bytes=MAX_BODY_BYTES):
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
            raise HTTPException(415, "Expected application/json")
        if request.headers.get("content-encoding", "identity").lower() != "identity":
            raise HTTPException(415, "Compressed requests are not supported")
        length = request.headers.get("content-length")
        if length is not None:
            try:
                size = int(length)
                if size < 0:
                    raise ValueError
            except ValueError:
                raise HTTPException(400, "Invalid Content-Length") from None
            if size > max_bytes:
                raise HTTPException(413, "Request too large")
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > max_bytes:
                raise HTTPException(413, "Request too large")
            body.extend(chunk)
        return bytes(body)

    async def parse_request(request: Request):
        result = await run_in_threadpool(_parse_payload, await read_body(request))
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    @router.post("/api/device/v1/external-search/parse")
    async def parse_device_search(request: Request):
        require_native_auth(request)
        return await parse_request(request)

    @router.post("/api/device/v1/external-search/web-preview")
    async def parse_web_preview(request: Request):
        # Separate, authenticated same-origin browser endpoint. No CORS,
        # outbound retrieval, storage, session issuance, or password transfer.
        require_same_origin_preview(request)
        return await parse_request(request)

    @router.post("/api/device/v1/external-search/web-validate")
    async def validate_web_search(request: Request):
        require_same_origin_preview(request)
        conditions = _validate_conditions(_decode_payload(await read_body(request)))
        return JSONResponse({"conditions": conditions}, headers={"Cache-Control": "no-store"})

    @router.post("/api/device/v1/external-search/web-search")
    async def parse_web_search_and_history(request: Request):
        require_same_origin_preview(request)
        if record_history is None:
            raise HTTPException(503, "Search history is unavailable")
        data = _decode_payload(await read_body(request))
        if not isinstance(data, dict) or set(data) != {"html", "area", "period", "category", "board", "keyword"}:
            raise HTTPException(422, "Expected HTML and search conditions")
        conditions = _validate_conditions({k: data[k] for k in ("area", "period", "category", "board", "keyword")})
        parsed = await run_in_threadpool(_parse_data, {
            "html": data["html"], "keyword": conditions["keyword"], "period": conditions["period"],
        })
        # Only a recognized, successfully parsed response records history.
        # Synthetic/readonly preview and validation never call this callback.
        try:
            history = await run_in_threadpool(record_history, **conditions)
        except Exception:
            # Do not hide search results or retry an uncertain commit.
            history = {"history_saved": False, "history": None}
        return JSONResponse({**parsed, **history}, headers={"Cache-Control": "no-store"})

    @router.post("/api/device/v1/external-search/web-ranking-parse")
    async def parse_web_ranking(request: Request):
        # Readonly: supplied HTML only. No requests, history writes or DB access.
        require_same_origin_preview(request)
        result = await run_in_threadpool(_parse_ranking_payload, await read_body(request))
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    @router.post("/api/device/v1/threads/web-page-parse")
    async def parse_web_thread_page(request: Request):
        require_same_origin_preview(request)
        data = _decode_payload(await read_body(request))
        if not isinstance(data, dict) or set(data) != {"html", "url"}:
            raise HTTPException(422, "Expected thread HTML and source URL")
        try:
            result = await run_in_threadpool(parse_device_thread_page, data["html"], data["url"])
        except ValueError:
            raise HTTPException(422, "Unrecognized or invalid thread response") from None
        response = JSONResponse(result, headers={"Cache-Control": "no-store"})
        if len(response.body) > MAX_BODY_BYTES:
            raise HTTPException(413, "Parsed response too large")
        return response

    @router.post("/api/device/v1/threads/web-post-results")
    async def web_post_results(request: Request):
        require_same_origin_preview(request)
        data = _decode_payload(await read_body(request, MAX_CACHE_BYTES))
        return await run_in_threadpool(_render_snapshot, request, data)

    @router.post("/api/device/v1/threads/web-cache-read")
    async def read_web_thread_cache(request: Request):
        require_same_origin_preview(request)
        if read_thread_cache is None:
            raise HTTPException(503, "Thread cache is unavailable")
        data = _decode_payload(await read_body(request))
        try:
            key = validate_cache_read(data)
        except ValueError:
            raise HTTPException(422, "Invalid thread URL") from None
        try:
            result = await run_in_threadpool(read_thread_cache, key)
        except CacheCapacityError:
            raise HTTPException(413, "Cached thread too large") from None
        except Exception:
            raise HTTPException(503, "Thread cache is unavailable") from None
        response = JSONResponse(result, headers={"Cache-Control": "no-store"})
        if len(response.body) > MAX_CACHE_BYTES:
            raise HTTPException(413, "Cached response too large")
        return response

    @router.post("/api/device/v1/threads/web-cache-save")
    async def save_web_thread_cache(request: Request):
        require_same_origin_preview(request)
        if write_thread_cache is None:
            raise HTTPException(503, "Thread cache is unavailable")
        data = _decode_payload(await read_body(request, MAX_CACHE_BYTES))
        try:
            key, posts = await run_in_threadpool(validate_cache_write, data)
        except (ValueError, OverflowError):
            raise HTTPException(422, "Invalid thread posts") from None
        try:
            result = await run_in_threadpool(write_thread_cache, key, posts)
        except CacheCapacityError:
            raise HTTPException(409, "Per-thread cached post limit exceeded") from None
        except Exception:
            # Do not retry an uncertain DB commit or expose DB details.
            raise HTTPException(503, "Thread cache save could not be confirmed") from None
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    @router.post("/api/device/v1/threads/web-thread-save")
    async def save_web_thread(request: Request):
        require_same_origin_preview(request)
        if save_thread is None:
            raise HTTPException(503, "Thread save unavailable")
        from device_thread_save import validate_thread_save
        data = _decode_payload(await read_body(request, MAX_CACHE_BYTES))
        try:
            args = await run_in_threadpool(validate_thread_save, data)
        except (ValueError, OverflowError):
            raise HTTPException(422, "Invalid thread") from None
        try:
            result = await run_in_threadpool(save_thread, *args)
        except Exception:
            raise HTTPException(503, "Thread save could not be confirmed") from None
        return JSONResponse(result, headers={"Cache-Control": "no-store"})

    return router

def _render_snapshot(request, data):
    """Read-only. Never resolve the URL or fall back to DB/server retrieval."""
    from types import SimpleNamespace
    from routers.external_search import render_thread_posts

    limits = {"title": 1000, "post_keyword": 200, "title_keyword": 200,
              "area": 12, "period": 16, "category": 12, "board": 12}
    if (not isinstance(data, dict)
            or set(data) != set(limits) | {"thread_url", "posts", "mode"}
            or data["mode"] not in ("", "or", "and")
            or any(not isinstance(data[k], str) or len(data[k]) > limit
                   or any(unicodedata.category(c) in {"Cc", "Cs"} for c in data[k])
                   for k, limit in limits.items())):
        raise HTTPException(422, "Invalid search conditions")
    try:
        url, posts = validate_cache_write({"thread_url": data["thread_url"], "posts": data["posts"]})
    except (ValueError, OverflowError):
        raise HTTPException(422, "Invalid thread snapshot") from None
    try:
        response = render_thread_posts(
            request, selected_thread=url, title_keyword=data["title_keyword"],
            post_keyword=data["post_keyword"], post_match_mode=data["mode"],
            area=data["area"], period=data["period"], board_category=data["category"],
            board_id=data["board"], db=None,
            snapshot=(data["title"], [SimpleNamespace(**post) for post in posts]),
        )
    except (OverflowError, RecursionError):
        raise HTTPException(413, "Expanded results too large") from None
    except Exception:
        raise HTTPException(500, "Unable to render thread results") from None
    if len(response.body) > 16 * 1024 * 1024:
        raise HTTPException(413, "Expanded results too large")
    response.headers.update({"Cache-Control": "no-store", "X-Personal-Search-Results": "1"})
    return response
