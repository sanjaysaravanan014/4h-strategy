"""Local TradingView-style Forex Terminal server (zero external dependencies).

Serves `terminal.html` and exposes JSON endpoints powered by `forex_scanner.py`
for scanning all 24 pairs, fetching 1h/4h candles, and managing the shortlist.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import forex_scanner as fs
import chart_vision_model

ROOT = Path(__file__).resolve().parent
SCAN_FILE = ROOT / "scan_shortlist.json"
SHORTLIST_FILE = ROOT / "user_shortlist.json"
FLAGGED_FILE = ROOT / "data" / "flagged_pairs.json"
DRAWINGS_FILE = ROOT / "data" / "user_drawings.json"
NEWS_CACHE_FILE = ROOT / "data" / "ff_news_cache.json"
USERS_FILE = ROOT / "data" / "users.json"
VOTES_FILE = ROOT / "data" / "community_votes.json"
JOURNAL_FILE = ROOT / "data" / "journal.json"
DISCORD_SENT_FILE = ROOT / "data" / "discord_sent.json"
DISCORD_NEWS_SENT_FILE = ROOT / "data" / "discord_news_sent.json"
DISCORD_COOLDOWN_SEC = 12 * 3600
AUTH_CONFIG_FILE = ROOT / "data" / "auth_config.json"
AUTH_SECRET_FILE = ROOT / "data" / "auth_secret.key"
USER_DATA_DIR = ROOT / "data" / "users"
NEWS_TTL_SEC = 6 * 3600
HTML_FILE = ROOT / "terminal.html"

_CANDLE_CACHE: dict[tuple[str, str], tuple[float, list[fs.Candle]]] = {}
_REFRESHING: set[tuple[str, str]] = set()
_CACHE_LOCK = threading.Lock()
_NEWS_LOCK = threading.Lock()
_FLAGGED_LOCK = threading.Lock()
_DRAWINGS_LOCK = threading.Lock()
_AUTH_LOCK = threading.Lock()
_VOTES_LOCK = threading.Lock()
_JOURNAL_LOCK = threading.Lock()
_DISCORD_LOCK = threading.Lock()

CACHE_TTL_SEC = 10.0


def _refresh_candles(pair: str, tf: str) -> list[fs.Candle]:
    """Fetch fresh 1h data and aggregate 4h bars for the terminal."""
    if tf in ("1h", "4h"):
        ticker = pair.replace("/", "") + "=X"
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=1h&range=25d"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode("utf-8"))

        result = data["chart"]["result"][0]
        timestamps = result.get("timestamp") or []
        quote = result["indicators"]["quote"][0]
        opens = quote.get("open") or []
        highs = quote.get("high") or []
        lows = quote.get("low") or []
        closes = quote.get("close") or []

        h1_candles: list[fs.Candle] = []
        buckets_4h: dict[int, fs.Candle] = {}
        for ts, o, h, l, c in zip(timestamps, opens, highs, lows, closes):
            if None in (o, h, l, c):
                continue
            ts_ms = int(ts) * 1000
            fo, fh, fl, fc = float(o), float(h), float(l), float(c)
            h1_candles.append(fs.Candle(ts_ms, fo, fh, fl, fc))
            b_ms = (ts_ms // 14_400_000) * 14_400_000
            if b_ms not in buckets_4h:
                buckets_4h[b_ms] = fs.Candle(b_ms, fo, fh, fl, fc)
            else:
                prev = buckets_4h[b_ms]
                prev.high = max(prev.high, fh)
                prev.low = min(prev.low, fl)
                prev.close = fc

        h1_tail = h1_candles[-220:]
        h4_tail = [buckets_4h[k] for k in sorted(buckets_4h)][-220:]
        ts_now = time.monotonic()
        with _CACHE_LOCK:
            _CANDLE_CACHE[(pair, "1h")] = (ts_now, h1_tail)
            _CANDLE_CACHE[(pair, "4h")] = (ts_now, h4_tail)
        if tf == "4h":
            return h4_tail
        return h1_tail

    candles = fs.fetch_candles(pair, tf, max_bars=220)
    with _CACHE_LOCK:
        _CANDLE_CACHE[(pair, tf)] = (time.monotonic(), candles)
    return candles


def _bg_refresh(pair: str, tf: str) -> None:
    key = (pair, tf)
    try:
        _refresh_candles(pair, tf)
    except Exception:
        pass
    finally:
        with _CACHE_LOCK:
            _REFRESHING.discard(key)


def fetch_chart_candles(pair: str, tf: str, max_bars: int = 220, use_cache: bool = True) -> list[fs.Candle]:
    """Stale-while-revalidate candle fetch: instant (<1ms) whenever cached."""
    now = time.monotonic()
    key = (pair, tf)
    if use_cache:
        with _CACHE_LOCK:
            hit = _CANDLE_CACHE.get(key)
            if hit:
                age = now - hit[0]
                if age >= CACHE_TTL_SEC and key not in _REFRESHING:
                    _REFRESHING.add(key)
                    threading.Thread(target=_bg_refresh, args=(pair, tf), daemon=True).start()
                return hit[1][-max_bars:]

    return _refresh_candles(pair, tf)[-max_bars:]


TERMINAL_TIMEFRAMES = ("4h", "1h")


def _scan_pair_all_tfs(pair: str) -> tuple[list[fs.Setup], list[str]]:
    found: list[fs.Setup] = []
    errs: list[str] = []
    for tf in ("1h",):
        try:
            candles = fetch_chart_candles(pair, tf, max_bars=220, use_cache=False)
            for fn in (fs.scan_bearish, fs.scan_bullish):
                res = fn(pair, tf, candles[-110:])
                if res:
                    found.append(res)
        except Exception as exc:
            errs.append(f"{pair} {tf}: {exc}")
    # 4h candles are aggregated from the 1h cache.
    for tf in ("4h",):
        try:
            agg_candles = fetch_chart_candles(pair, tf, max_bars=220, use_cache=True)
            for fn in (fs.scan_bearish, fs.scan_bullish):
                res = fn(pair, tf, agg_candles[-110:])
                if res:
                    found.append(res)
        except Exception as exc:
            errs.append(f"{pair} {tf}: {exc}")
    return found, errs


def run_full_scan() -> dict:
    """Run parallel 24-pair scan on 4h and 1h bars."""
    setups: list[fs.Setup] = []
    errors: list[str] = []

    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {pool.submit(_scan_pair_all_tfs, pair): pair for pair in fs.FOREX_PAIRS}
        for fut in as_completed(futures):
            pair = futures[fut]
            try:
                f_setups, f_errs = fut.result()
                setups.extend(f_setups)
                errors.extend(f_errs)
            except Exception as exc:
                errors.append(f"{pair}: {exc}")

    setups.sort(key=lambda s: (s.distance_pips, s.bars_waiting))
    setup_list = [asdict(s) for s in setups]

    payload = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "total_pairs": len(fs.FOREX_PAIRS),
        "pairs": fs.FOREX_PAIRS,
        "setups": setup_list,
        "errors": errors,
    }
    SCAN_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def load_cached_scan() -> dict:
    if SCAN_FILE.exists():
        data = json.loads(SCAN_FILE.read_text(encoding="utf-8"))
        data.setdefault("pairs", fs.FOREX_PAIRS)
        return data
    return run_full_scan()


def load_shortlist(scan_data: dict) -> list[str]:
    if SHORTLIST_FILE.exists():
        return json.loads(SHORTLIST_FILE.read_text(encoding="utf-8"))
    seen: list[str] = []
    for s in scan_data.get("setups", []):
        if s.get("status") == "Pending @ 0.75" and s["pair"] not in seen:
            seen.append(s["pair"])
    return seen


def _load_json_file(path: Path, default):
    if path.exists():
        raw = path.read_text(encoding="utf-8").strip()
        if raw:
            data = json.loads(raw)
            if isinstance(data, type(default)):
                return data
    return default


def _save_json_file(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


SESSION_COOKIE = "fx_session"
SESSION_TTL_SEC = 30 * 24 * 3600
DEFAULT_ADMIN_EMAILS = {"sanjay.saravanan014@gmail.com"}


def _get_admin_emails() -> set[str]:
    emails = set(DEFAULT_ADMIN_EMAILS)
    env_admins = os.environ.get("ADMIN_EMAILS", "").strip()
    if env_admins:
        for e in env_admins.split(","):
            if e.strip():
                emails.add(e.strip().lower())
    return emails


def _is_permanent_admin(email: str) -> bool:
    return (email or "").strip().lower() in _get_admin_emails()


def _get_auth_secret() -> bytes:
    env_secret = os.environ.get("AUTH_SECRET", "").strip()
    if env_secret:
        return env_secret.encode("utf-8")
    if AUTH_SECRET_FILE.exists():
        raw = AUTH_SECRET_FILE.read_text(encoding="utf-8").strip()
        if raw:
            return raw.encode("utf-8")
    secret = secrets.token_hex(32)
    AUTH_SECRET_FILE.parent.mkdir(parents=True, exist_ok=True)
    AUTH_SECRET_FILE.write_text(secret, encoding="utf-8")
    return secret.encode("utf-8")


def _get_google_client_id() -> str:
    env_cid = os.environ.get("GOOGLE_CLIENT_ID", "").strip()
    if env_cid:
        return env_cid
    cfg = _load_json_file(AUTH_CONFIG_FILE, {})
    return str(cfg.get("google_client_id") or "").strip()


def _get_google_client_secret() -> str:
    env_sec = os.environ.get("GOOGLE_CLIENT_SECRET", "").strip()
    if env_sec:
        return env_sec
    cfg = _load_json_file(AUTH_CONFIG_FILE, {})
    return str(cfg.get("google_client_secret") or "").strip()


def _sign_oauth_state() -> str:
    payload = f"{secrets.token_urlsafe(16)}.{int(time.time())}".encode("ascii")
    body = _b64url_encode(payload)
    sig = hmac.new(_get_auth_secret(), body.encode("ascii"), hashlib.sha256).digest()
    return f"{body}.{_b64url_encode(sig)}"


def _verify_oauth_state(token: str) -> bool:
    if not token or "." not in token:
        return False
    try:
        body, sig_str = token.split(".", 1)
        expected = hmac.new(_get_auth_secret(), body.encode("ascii"), hashlib.sha256).digest()
        if not hmac.compare_digest(expected, _b64url_decode(sig_str)):
            return False
        raw = _b64url_decode(body).decode("ascii")
        _, ts_str = raw.rsplit(".", 1)
        return (int(time.time()) - int(ts_str)) <= 600
    except Exception:
        return False


def _exchange_google_code(code: str, redirect_uri: str) -> dict:
    """Exchange Google OAuth2 authorization code for verified user profile."""
    cid = _get_google_client_id()
    csec = _get_google_client_secret()
    if not cid or not csec:
        raise ValueError("Google OAuth Client ID and Client Secret are required")
    body = urllib.parse.urlencode({
        "code": code,
        "client_id": cid,
        "client_secret": csec,
        "redirect_uri": redirect_uri,
        "grant_type": "authorization_code",
    }).encode("utf-8")
    req = urllib.request.Request(
        "https://oauth2.googleapis.com/token",
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded", "User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(req, timeout=12) as resp:
        tok_data = json.loads(resp.read().decode("utf-8"))
    access_token = tok_data.get("access_token")
    if not access_token:
        raise ValueError(tok_data.get("error_description") or "Failed to obtain Google access token")
    u_req = urllib.request.Request(
        "https://openidconnect.googleapis.com/v1/userinfo",
        headers={"Authorization": f"Bearer {access_token}", "User-Agent": "Mozilla/5.0"},
    )
    with urllib.request.urlopen(u_req, timeout=12) as u_resp:
        info = json.loads(u_resp.read().decode("utf-8"))
    if not info.get("sub") or not info.get("email"):
        raise ValueError("Incomplete Google profile")
    if info.get("email_verified") is False:
        raise ValueError("Google email is not verified")
    return info


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def _sign_session(user: dict | str) -> str:
    if isinstance(user, dict):
        data = {
            "uid": str(user.get("id") or ""),
            "email": str(user.get("email") or "").strip().lower(),
            "name": str(user.get("name") or ""),
            "picture": str(user.get("picture") or ""),
            "provider": str(user.get("provider") or "google"),
            "exp": int(time.time()) + SESSION_TTL_SEC,
        }
    else:
        data = {"uid": str(user), "exp": int(time.time()) + SESSION_TTL_SEC}
    payload = json.dumps(data, separators=(",", ":")).encode("utf-8")
    body = _b64url_encode(payload)
    sig = hmac.new(_get_auth_secret(), body.encode("ascii"), hashlib.sha256).digest()
    return f"{body}.{_b64url_encode(sig)}"


def _verify_session_payload(token: str) -> dict | None:
    if not token or "." not in token:
        return None
    try:
        body, sig_str = token.split(".", 1)
        expected = hmac.new(_get_auth_secret(), body.encode("ascii"), hashlib.sha256).digest()
        if not hmac.compare_digest(expected, _b64url_decode(sig_str)):
            return None
        payload = json.loads(_b64url_decode(body).decode("utf-8"))
        if int(payload.get("exp", 0)) < int(time.time()):
            return None
        if not str(payload.get("uid") or ""):
            return None
        return payload
    except Exception:
        return None


def _verify_session(token: str) -> str | None:
    payload = _verify_session_payload(token)
    return str(payload.get("uid") or "") or None if payload else None


def _user_data_paths(user_id: str | None) -> tuple[Path, Path, Path]:
    """Return (flagged_path, drawings_path, shortlist_path) for a user or global fallback."""
    if not user_id:
        return FLAGGED_FILE, DRAWINGS_FILE, SHORTLIST_FILE
    safe_uid = re.sub(r"[^a-zA-Z0-9_.-]", "_", user_id)
    base = USER_DATA_DIR / safe_uid
    return base / "flagged_pairs.json", base / "drawings.json", base / "shortlist.json"


def _sanitize_user(u: dict) -> dict:
    return {
        "id": u.get("id", ""),
        "email": u.get("email", ""),
        "name": u.get("name", ""),
        "picture": u.get("picture", ""),
        "provider": u.get("provider", "local"),
        "role": u.get("role", "member"),
        "status": u.get("status", "active"),
        "created_at": u.get("created_at", ""),
        "last_seen": u.get("last_seen", ""),
    }


def _upsert_user(user_id: str, email: str, name: str, picture: str, provider: str) -> tuple[dict, str | None]:
    """Create or update a user record; returns (user_dict, error_message)."""
    now_iso = datetime.now(timezone.utc).isoformat()
    norm_email = (email or "").strip().lower()
    is_perm_admin = _is_permanent_admin(norm_email)
    with _AUTH_LOCK:
        users = _load_json_file(USERS_FILE, {})
        existing = users.get(user_id)
        if not existing and norm_email:
            for uid, u in users.items():
                if str(u.get("email") or "").lower() == norm_email:
                    existing = u
                    user_id = uid
                    break
        if existing:
            if not is_perm_admin and existing.get("status") == "disabled":
                return {}, "Account is disabled by an administrator"
            if is_perm_admin:
                existing["role"] = "admin"
                existing["status"] = "active"
            existing["name"] = name or existing.get("name") or norm_email.split("@")[0]
            if picture:
                existing["picture"] = picture
            if provider == "google":
                existing["provider"] = "google"
            existing["last_seen"] = now_iso
            users[user_id] = existing
            _save_json_file(USERS_FILE, users)
            return _sanitize_user(existing), None

        role = "admin" if is_perm_admin else "member"
        record = {
            "id": user_id,
            "email": norm_email,
            "name": name or norm_email.split("@")[0],
            "picture": picture,
            "provider": provider,
            "role": role,
            "status": "active",
            "created_at": now_iso,
            "last_seen": now_iso,
        }
        users[user_id] = record
        _save_json_file(USERS_FILE, users)
        return _sanitize_user(record), None


def _verify_google_id_token(credential: str) -> dict:
    """Verify Google Identity Services ID token via Google's tokeninfo endpoint."""
    url = "https://oauth2.googleapis.com/tokeninfo?id_token=" + urllib.parse.quote(credential, safe="")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        info = json.loads(resp.read().decode("utf-8"))
    if "error" in info or not info.get("sub"):
        raise ValueError(info.get("error_description") or "Invalid Google token")
    email_verified = str(info.get("email_verified", "")).lower() == "true"
    if not email_verified:
        raise ValueError("Google email is not verified")
    expected_cid = _get_google_client_id()
    if expected_cid and info.get("aud") != expected_cid:
        raise ValueError("Google token audience mismatch")
    return info


def _load_env_var(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if val:
        return val
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == name:
                return v.strip().strip('"').strip("'")
    return ""


def _rate_chart_with_gemini(image_b64: str, setup: dict | None, pair: str, tf: str, entry_level: float, news_soon: bool) -> dict:
    """Rate a chart on-demand using Gemini Vision."""
    key = _load_env_var("GEMINI_API_KEY")
    if not key:
        raise ValueError("GEMINI_API_KEY not configured on server")

    direction = (setup or {}).get("direction", "")
    prompt = (
        "You are an expert Forex trader grading a setup strictly against the user's LQ Grab + body-closure BOS + "
        "FVG (0.5 equilibrium) + 0.75/0.81 Fib strategy.\n"
        "High score (8-10): Clear prior swing Liquidity Grab, strong impulsive directional displacement (NOT choppy overlapping bars), "
        "decisive BOS body closure, clean FVG/OB sitting at 0.75/0.81, clean structure.\n"
        "Low score / Reasons to avoid: Choppy sideways candles, weak/slow leg, single aggressive candle pushing 0.5->0.75, "
        "unclear liquidity sweep, already mitigated/chopped entry, or High-Impact news nearby.\n"
        f"Current Chart: {pair} ({tf}), Direction: {direction or 'Unknown'}, Entry Level: {entry_level}, "
        f"FVG: {(setup or {}).get('fvg_zone', 'N/A')}, Bars Waiting: {(setup or {}).get('bars_waiting', 'N/A')}, "
        f"High-Impact News Within 1h: {news_soon}.\n"
        "Return strict JSON: {\"score\": <1-10 int>, \"verdict\": \"TAKE\"|\"CAUTION\"|\"AVOID\", "
        "\"summary\": \"<1 concise sentence>\", \"reasons_to_avoid\": [\"<reason 1>\", ...]}"
    )

    parts: list[dict] = [{"text": prompt}]
    if image_b64:
        clean_b64 = image_b64.split(",", 1)[-1]
        mime = "image/jpeg" if "image/jpeg" in image_b64[:40] else "image/png"
        parts.append({"inline_data": {"mime_type": mime, "data": clean_b64}})

    payload = json.dumps({
        "contents": [{"parts": parts}],
        "generationConfig": {"responseMimeType": "application/json", "temperature": 0.2},
    }).encode("utf-8")

    last_err = None
    for model in ("gemini-3.5-flash-lite", "gemini-flash-latest", "gemini-3.5-flash"):
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={key}"
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            text = raw["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(text)
            parsed["model"] = model
            return parsed
        except Exception as exc:
            last_err = exc
    raise RuntimeError(f"Gemini Vision failed: {last_err}")


def _get_discord_webhook_urls() -> list[str]:
    urls: list[str] = []
    for var in ("DISCORD_WEBHOOK_URL", "DISCORD_WEBHOOK_URL_2"):
        val = _load_env_var(var)
        if val and val not in urls:
            urls.append(val)
    extra = _load_env_var("DISCORD_WEBHOOK_URLS")
    if extra:
        for part in extra.split(","):
            u = part.strip()
            if u and u not in urls:
                urls.append(u)
    return urls


def _build_multipart_discord(payload_json: dict, img_bytes: bytes | None, filename: str = "chart.jpg") -> tuple[bytes, str]:
    boundary = f"----FxTerm{secrets.token_hex(12)}"
    parts: list[bytes] = []
    parts.append(
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="payload_json"\r\n'
        f"Content-Type: application/json\r\n\r\n"
        f"{json.dumps(payload_json)}\r\n".encode("utf-8")
    )
    if img_bytes:
        parts.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="files[0]"; filename="{filename}"\r\n'
            f"Content-Type: image/jpeg\r\n\r\n".encode("utf-8")
            + img_bytes
            + b"\r\n"
        )
    parts.append(f"--{boundary}--\r\n".encode("utf-8"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def _send_discord_vote_alert(summary: dict, setup: dict | None, image_b64: str) -> None:
    urls = _get_discord_webhook_urls()
    if not urls:
        return
    key = str(summary.get("key") or "")
    pair, _, tf = key.partition("|")
    take_n = int(summary.get("take_count") or 0)
    skip_n = int(summary.get("skip_count") or 0)
    total = int(summary.get("total") or 0)
    take_pct = summary.get("take_pct", 0)
    skip_pct = summary.get("skip_pct", 0)

    lines = [
        f"**4H Strategy Community Alert — `{pair}` ({tf})**",
        f"Votes: **Take {take_pct}%** · Skip {skip_pct}%",
    ]
    if isinstance(setup, dict) and setup:
        direction = setup.get("direction", "")
        if direction:
            lines.append(f"Direction: **{direction}**")
        entry = setup.get("entry_081")
        sl = setup.get("sl_100")
        tp = setup.get("tp_000")
        if entry is not None and sl is not None and tp is not None:
            lines.append(f"Entry (0.75): `{entry}` | SL: `{sl}` | TP: `{tp}`")
        fvg = setup.get("fvg_zone")
        if fvg:
            lines.append(f"FVG: `{fvg}`")

    payload_json: dict = {"content": "\n".join(lines)}
    img_bytes: bytes | None = None
    filename = "chart.jpg"
    if image_b64:
        try:
            header, _, b64_part = image_b64.partition(",")
            raw_b64 = b64_part if b64_part else header
            if "image/png" in header:
                filename = "chart.png"
            img_bytes = base64.b64decode(raw_b64)
            payload_json["embeds"] = [{
                "title": f"{pair} ({tf})",
                "image": {"url": f"attachment://{filename}"},
            }]
        except Exception:
            img_bytes = None

    body, content_type = _build_multipart_discord(payload_json, img_bytes, filename)
    for url in urls:
        try:
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": content_type, "User-Agent": "4h-strategy-terminal/1.0"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=15):
                pass
        except Exception:
            continue


def _maybe_trigger_discord_alert(summary: dict, setup: dict | None, image_b64: str) -> bool:
    urls = _get_discord_webhook_urls()
    if not urls:
        return False
    try:
        min_votes = max(1, int(_load_env_var("DISCORD_MIN_VOTES") or "2"))
    except ValueError:
        min_votes = 2
    if int(summary.get("take_count") or 0) < min_votes:
        return False
    key = str(summary.get("key") or "")
    now = time.time()
    with _DISCORD_LOCK:
        sent = _load_json_file(DISCORD_SENT_FILE, {})
        last_ts = float(sent.get(key) or 0.0)
        if last_ts and (now - last_ts) < DISCORD_COOLDOWN_SEC:
            return False
        sent[key] = now
        _save_json_file(DISCORD_SENT_FILE, sent)
    threading.Thread(
        target=_send_discord_vote_alert,
        args=(dict(summary), setup, image_b64),
        daemon=True,
    ).start()
    return True


def _gsheet_webhook_url() -> str:
    return _load_env_var("GOOGLE_SHEETS_WEBHOOK_URL")


def _gsheet_post(payload: dict) -> None:
    url = _gsheet_webhook_url()
    if not url:
        return
    try:
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "User-Agent": "4h-strategy-terminal/1.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15):
            pass
    except Exception:
        pass


def _compute_vote_summary(key: str, key_votes: dict, current_uid: str | None) -> dict:
    take_count = 0
    skip_count = 0
    for v in key_votes.values():
        choice = v.get("vote") if isinstance(v, dict) else v
        if choice == "take":
            take_count += 1
        elif choice == "skip":
            skip_count += 1
    total = take_count + skip_count
    take_pct = round((take_count / total) * 100) if total > 0 else 0
    skip_pct = (100 - take_pct) if total > 0 else 0
    user_entry = key_votes.get(current_uid) if current_uid else None
    user_vote = user_entry.get("vote") if isinstance(user_entry, dict) else user_entry
    if user_vote not in ("take", "skip"):
        user_vote = None
    return {
        "key": key,
        "take_count": take_count,
        "skip_count": skip_count,
        "total": total,
        "take_pct": take_pct,
        "skip_pct": skip_pct,
        "user_vote": user_vote,
    }


def _get_high_impact_news() -> list[dict]:
    """Fetch and cache high-impact events for the upcoming calendar week."""
    with _NEWS_LOCK:
        cached_events: list[dict] = []
        if NEWS_CACHE_FILE.exists():
            try:
                cached = json.loads(NEWS_CACHE_FILE.read_text(encoding="utf-8"))
                cached_events = cached.get("events") or []
                if time.time() - float(cached.get("fetched_at", 0)) < NEWS_TTL_SEC:
                    return cached_events
            except Exception:
                pass
        try:
            req = urllib.request.Request(
                "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
                headers={"User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            events = []
            now = datetime.now(timezone.utc).timestamp() * 1000
            week_end = now + 7 * 24 * 60 * 60 * 1000
            for item in raw:
                if item.get("impact") != "High":
                    continue
                country = str(item.get("country") or "").upper()
                date_str = str(item.get("date") or "")
                if not country or not date_str:
                    continue
                try:
                    dt = datetime.fromisoformat(date_str)
                    ts_ms = int(dt.timestamp() * 1000)
                    if now <= ts_ms <= week_end:
                        events.append({"country": country, "title": str(item.get("title") or "").strip(), "ts_ms": ts_ms, "date": date_str})
                except Exception:
                    continue
            NEWS_CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
            NEWS_CACHE_FILE.write_text(json.dumps({"fetched_at": time.time(), "events": events}, indent=2), encoding="utf-8")
            return events
        except Exception:
            return cached_events


class TerminalHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args) -> None:
        return  # Keep console clean

    def _send_json(self, obj: object, status: int = HTTPStatus.OK, set_cookies: list[str] | None = None) -> None:
        body = json.dumps(obj, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if set_cookies:
            for c in set_cookies:
                self.send_header("Set-Cookie", c)
        self.end_headers()
        self.wfile.write(body)

    def _get_cookie(self, name: str) -> str | None:
        cookie_hdr = self.headers.get("Cookie", "")
        for part in cookie_hdr.split(";"):
            k, _, v = part.strip().partition("=")
            if k == name:
                return urllib.parse.unquote(v)
        return None

    def _current_user(self) -> dict | None:
        token = self._get_cookie(SESSION_COOKIE)
        payload = _verify_session_payload(token) if token else None
        if not payload:
            return None
        uid = str(payload.get("uid") or "")
        if not uid:
            return None
        with _AUTH_LOCK:
            users = _load_json_file(USERS_FILE, {})
            u = users.get(uid)
            if not u:
                email = str(payload.get("email") or "").strip().lower()
                if not email:
                    return None
                now_iso = datetime.now(timezone.utc).isoformat()
                u = {
                    "id": uid,
                    "email": email,
                    "name": str(payload.get("name") or email.split("@")[0]),
                    "picture": str(payload.get("picture") or ""),
                    "provider": str(payload.get("provider") or "google"),
                    "role": "admin" if _is_permanent_admin(email) else "member",
                    "status": "active",
                    "created_at": now_iso,
                    "last_seen": now_iso,
                }
                users[uid] = u
                _save_json_file(USERS_FILE, users)
                return _sanitize_user(u)
            is_perm_admin = _is_permanent_admin(str(u.get("email") or ""))
            if is_perm_admin:
                changed = False
                if u.get("role") != "admin":
                    u["role"] = "admin"
                    changed = True
                if u.get("status") != "active":
                    u["status"] = "active"
                    changed = True
                if changed:
                    users[uid] = u
                    _save_json_file(USERS_FILE, users)
            elif u.get("status") == "disabled":
                return None
            return _sanitize_user(u)

    def _request_origin(self) -> str:
        proto = self.headers.get("X-Forwarded-Proto", "http").split(",")[0].strip()
        host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host") or "127.0.0.1:8765"
        host = host.split(",")[0].strip()
        return f"{proto}://{host}"

    def _redirect(self, location: str, set_cookies: list[str] | None = None) -> None:
        self.send_response(HTTPStatus.FOUND)
        self.send_header("Location", location)
        if set_cookies:
            for c in set_cookies:
                self.send_header("Set-Cookie", c)
        self.end_headers()

    def _session_cookie_header(self, user: dict | str) -> str:
        tok = urllib.parse.quote(_sign_session(user), safe="")
        return f"{SESSION_COOKIE}={tok}; Path=/; HttpOnly; SameSite=Lax; Max-Age={SESSION_TTL_SEC}"

    def _clear_cookie_header(self) -> str:
        return f"{SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8"))

    def _send_html(self, html_path: Path) -> None:
        body = html_path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/":
            if not HTML_FILE.exists():
                self._send_json({"error": "terminal.html missing"}, HTTPStatus.NOT_FOUND)
                return
            self._send_html(HTML_FILE)
            return

        if parsed.path == "/api/cached-scan":
            scan_data = load_cached_scan()
            user = self._current_user()
            _, _, sl_path = _user_data_paths(user["id"] if user else None)
            if sl_path.exists():
                scan_data["shortlist"] = _load_json_file(sl_path, [])
            else:
                scan_data["shortlist"] = load_shortlist(scan_data)
            self._send_json(scan_data)
            return

        if parsed.path == "/api/scan":
            scan_data = run_full_scan()
            pending_pairs: list[str] = []
            for s in scan_data["setups"]:
                if s["status"] == "Pending @ 0.75" and s["pair"] not in pending_pairs:
                    pending_pairs.append(s["pair"])
            user = self._current_user()
            _, _, sl_path = _user_data_paths(user["id"] if user else None)
            _save_json_file(sl_path, pending_pairs)
            scan_data["shortlist"] = pending_pairs
            self._send_json(scan_data)
            return

        if parsed.path == "/api/candles":
            qs = urllib.parse.parse_qs(parsed.query)
            pair = qs.get("pair", ["EUR/USD"])[0]
            tf = qs.get("tf", ["1h"])[0]
            force = qs.get("force", ["0"])[0] == "1"
            if pair not in fs.FOREX_PAIRS or tf not in ("1h", "4h"):
                self._send_json({"error": "Invalid pair or timeframe"}, HTTPStatus.BAD_REQUEST)
                return
            try:
                candles = fetch_chart_candles(pair, tf, use_cache=not force)
                by_sec: dict[int, dict] = {}
                for c in candles:
                    t_sec = c.ts_ms // 1000
                    by_sec[t_sec] = {
                        "time": t_sec,
                        "open": c.open,
                        "high": c.high,
                        "low": c.low,
                        "close": c.close,
                    }
                bars = [by_sec[t] for t in sorted(by_sec)]
                setups: list[dict] = []
                for fn in (fs.scan_bearish, fs.scan_bullish):
                    res = fn(pair, tf, candles[-110:])
                    if res:
                        setups.append(asdict(res))
                self._send_json({
                    "pair": pair,
                    "tf": tf,
                    "precision": 3 if pair.endswith("JPY") else 5,
                    "bars": bars,
                    "setups": setups,
                })
            except Exception as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)
            return

        if parsed.path == "/api/news":
            self._send_json({"events": _get_high_impact_news()})
            return

        if parsed.path == "/api/sync":
            user = self._current_user()
            fl_path, dr_path, _ = _user_data_paths(user["id"] if user else None)
            with _FLAGGED_LOCK:
                flagged = _load_json_file(fl_path, [])
            with _DRAWINGS_LOCK:
                drawings = _load_json_file(dr_path, {})
            self._send_json({"flagged": flagged, "drawings": drawings, "user": user})
            return

        if parsed.path == "/api/auth/me":
            user = self._current_user()
            with _AUTH_LOCK:
                users = _load_json_file(USERS_FILE, {})
            cid = _get_google_client_id()
            csec = _get_google_client_secret()
            self._send_json({
                "user": user,
                "google_client_id": cid,
                "google_oauth_ready": bool(cid and csec),
                "total_users": len(users),
            })
            return

        if parsed.path == "/api/auth/google/login":
            cid = _get_google_client_id()
            csec = _get_google_client_secret()
            if not cid or not csec:
                self._redirect("/?auth_error=" + urllib.parse.quote("Google OAuth Client ID and Secret are not configured"))
                return
            state_tok = _sign_oauth_state()
            redirect_uri = self._request_origin() + "/api/auth/google/callback"
            params = urllib.parse.urlencode({
                "client_id": cid,
                "redirect_uri": redirect_uri,
                "response_type": "code",
                "scope": "openid email profile",
                "access_type": "online",
                "prompt": "select_account",
                "state": state_tok,
            })
            state_cookie = f"fx_oauth_state={urllib.parse.quote(state_tok, safe='')}; Path=/; HttpOnly; SameSite=Lax; Max-Age=600"
            self._redirect("https://accounts.google.com/o/oauth2/v2/auth?" + params, set_cookies=[state_cookie])
            return

        if parsed.path == "/api/auth/google/callback":
            qs = urllib.parse.parse_qs(parsed.query)
            clear_state = "fx_oauth_state=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
            if qs.get("error"):
                err_msg = qs.get("error_description", qs.get("error"))[0]
                self._redirect("/?auth_error=" + urllib.parse.quote(err_msg), set_cookies=[clear_state])
                return
            code = qs.get("code", [""])[0]
            state_param = qs.get("state", [""])[0]
            state_cookie = self._get_cookie("fx_oauth_state") or ""
            if not code or not state_param or state_param != state_cookie or not _verify_oauth_state(state_param):
                self._redirect("/?auth_error=" + urllib.parse.quote("Invalid or expired OAuth state"), set_cookies=[clear_state])
                return
            try:
                redirect_uri = self._request_origin() + "/api/auth/google/callback"
                info = _exchange_google_code(code, redirect_uri)
                uid = f"google:{info['sub']}"
                email = str(info.get("email") or "").strip().lower()
                name = str(info.get("name") or email.split("@")[0]).strip()
                picture = str(info.get("picture") or "").strip()
                saved_user, err = _upsert_user(uid, email, name, picture, "google")
                if err:
                    self._redirect("/?auth_error=" + urllib.parse.quote(err), set_cookies=[clear_state])
                    return
                self._redirect("/", set_cookies=[clear_state, self._session_cookie_header(saved_user)])
            except Exception as exc:
                self._redirect("/?auth_error=" + urllib.parse.quote(str(exc)), set_cookies=[clear_state])
            return

        if parsed.path == "/api/users":
            user = self._current_user()
            if not user:
                self._send_json({"error": "Authentication required"}, HTTPStatus.UNAUTHORIZED)
                return
            if user.get("role") != "admin":
                self._send_json({"error": "Admin privileges required"}, HTTPStatus.FORBIDDEN)
                return
            with _AUTH_LOCK:
                users = _load_json_file(USERS_FILE, {})
            user_list = [_sanitize_user(u) for u in users.values()]
            user_list.sort(key=lambda u: (0 if u["role"] == "admin" else 1, u["name"].lower()))
            self._send_json({"users": user_list, "google_client_id": _get_google_client_id()})
            return

        if parsed.path == "/api/journal":
            with _JOURNAL_LOCK:
                entries = _load_json_file(JOURNAL_FILE, [])
                if not isinstance(entries, list):
                    entries = []
            self._send_json({"entries": entries})
            return

        if parsed.path == "/api/votes":
            qs = urllib.parse.parse_qs(parsed.query)
            key = qs.get("key", [""])[0].strip()
            user = self._current_user()
            uid = user["id"] if user else None
            with _VOTES_LOCK:
                all_votes = _load_json_file(VOTES_FILE, {})
            if key:
                summary = _compute_vote_summary(key, all_votes.get(key, {}), uid)
                self._send_json(summary)
            else:
                summaries = {k: _compute_vote_summary(k, v, uid) for k, v in all_votes.items() if isinstance(v, dict)}
                self._send_json({"votes": summaries})
            return

        self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        user = self._current_user()

        if parsed.path == "/api/shortlist":
            data = self._read_json()
            pairs = [p for p in data.get("shortlist", []) if p in fs.FOREX_PAIRS]
            _, _, sl_path = _user_data_paths(user["id"] if user else None)
            _save_json_file(sl_path, pairs)
            self._send_json({"shortlist": pairs})
            return

        try:
            if parsed.path == "/api/auth/google":
                data = self._read_json()
                credential = str(data.get("credential") or "").strip()
                if not credential:
                    raise ValueError("Missing Google credential")
                info = _verify_google_id_token(credential)
                uid = f"google:{info['sub']}"
                email = str(info.get("email") or "").strip().lower()
                name = str(info.get("name") or email.split("@")[0]).strip()
                picture = str(info.get("picture") or "").strip()
                saved_user, err = _upsert_user(uid, email, name, picture, "google")
                if err:
                    self._send_json({"error": err}, HTTPStatus.FORBIDDEN)
                    return
                self._send_json({"ok": True, "user": saved_user}, set_cookies=[self._session_cookie_header(saved_user)])
                return

            if parsed.path == "/api/auth/logout":
                self._send_json({"ok": True}, set_cookies=[self._clear_cookie_header()])
                return

            if parsed.path == "/api/auth/config":
                with _AUTH_LOCK:
                    users = _load_json_file(USERS_FILE, {})
                if users and (not user or user.get("role") != "admin"):
                    self._send_json({"error": "Admin privileges required"}, HTTPStatus.FORBIDDEN)
                    return
                data = self._read_json()
                existing_cfg = _load_json_file(AUTH_CONFIG_FILE, {})
                cid = str(data.get("google_client_id") or "").strip()
                csec = str(data.get("google_client_secret") or "").strip()
                if not csec and existing_cfg.get("google_client_secret"):
                    csec = str(existing_cfg.get("google_client_secret"))
                _save_json_file(AUTH_CONFIG_FILE, {"google_client_id": cid, "google_client_secret": csec})
                self._send_json({"ok": True, "google_client_id": cid, "google_oauth_ready": bool(cid and csec)})
                return

            if parsed.path == "/api/users/manage":
                if not user or user.get("role") != "admin":
                    self._send_json({"error": "Admin privileges required"}, HTTPStatus.FORBIDDEN)
                    return
                data = self._read_json()
                action = str(data.get("action") or "")
                target_id = str(data.get("user_id") or "")
                if not target_id:
                    raise ValueError("user_id required")
                with _AUTH_LOCK:
                    users = _load_json_file(USERS_FILE, {})
                    if target_id not in users:
                        raise ValueError("User not found")
                    target = users[target_id]
                    target_is_perm_admin = _is_permanent_admin(str(target.get("email") or ""))
                    if action == "set_role":
                        new_role = str(data.get("role") or "")
                        if new_role not in ("admin", "member"):
                            raise ValueError("Invalid role")
                        if target_is_perm_admin and new_role != "admin":
                            raise ValueError("Cannot demote permanent admin")
                        if target_id == user["id"] and new_role != "admin":
                            raise ValueError("Cannot demote yourself")
                        target["role"] = new_role
                    elif action == "set_status":
                        new_status = str(data.get("status") or "")
                        if new_status not in ("active", "disabled"):
                            raise ValueError("Invalid status")
                        if target_is_perm_admin and new_status == "disabled":
                            raise ValueError("Cannot disable permanent admin")
                        if target_id == user["id"] and new_status == "disabled":
                            raise ValueError("Cannot disable yourself")
                        target["status"] = new_status
                    elif action == "delete":
                        if target_is_perm_admin:
                            raise ValueError("Cannot delete permanent admin")
                        if target_id == user["id"]:
                            raise ValueError("Cannot delete yourself")
                        users.pop(target_id, None)
                    else:
                        raise ValueError("Unknown action")
                    _save_json_file(USERS_FILE, users)
                    user_list = [_sanitize_user(u) for u in users.values()]
                user_list.sort(key=lambda u: (0 if u["role"] == "admin" else 1, u["name"].lower()))
                self._send_json({"ok": True, "users": user_list})
                return

            if parsed.path == "/api/ai/combined":
                data = self._read_json()
                img = str(data.get("image_b64") or "")
                if not img:
                    raise ValueError("image_b64 is required")
                pair = str(data.get("pair") or "")
                tf = str(data.get("tf") or "")
                setup = data.get("setup")
                gemini = _rate_chart_with_gemini(
                    img,
                    setup,
                    pair,
                    tf,
                    float(data.get("entry_level", 0.75)),
                    bool(data.get("news_soon", False)),
                )
                gemini_raw_score = float(gemini.get("score", 0))
                if not 1 <= gemini_raw_score <= 10:
                    raise ValueError("Gemini returned a score outside the expected 1–10 range")
                gemini_score = gemini_raw_score * 10.0
                pretrained_score = chart_vision_model.score_chart(img)
                combined_score = (gemini_score + pretrained_score) / 2.0
                self._send_json({
                    "ok": True,
                    "result": {
                        "pair": pair,
                        "tf": tf,
                        "gemini_score": round(gemini_score, 1),
                        "pretrained_score": round(pretrained_score, 1),
                        "combined_score": round(combined_score, 1),
                        "gemini": gemini,
                        "score_note": "Experimental average of two model scores; not a win probability.",
                    },
                })
                return

            if parsed.path == "/api/votes":
                if not user:
                    self._send_json({"error": "Sign in required to vote"}, HTTPStatus.UNAUTHORIZED)
                    return
                data = self._read_json()
                key = str(data.get("key") or "").strip()
                vote = data.get("vote")
                if not key or "|" not in key:
                    raise ValueError("Valid setup key (pair|tf) is required")
                if vote not in ("take", "skip", None):
                    raise ValueError("vote must be 'take', 'skip', or null")
                with _VOTES_LOCK:
                    all_votes = _load_json_file(VOTES_FILE, {})
                    key_votes = all_votes.get(key)
                    if not isinstance(key_votes, dict):
                        key_votes = {}
                    if vote is None:
                        key_votes.pop(user["id"], None)
                    else:
                        key_votes[user["id"]] = {
                            "vote": vote,
                            "updated_at": datetime.now(timezone.utc).isoformat(),
                        }
                    if key_votes:
                        all_votes[key] = key_votes
                    else:
                        all_votes.pop(key, None)
                    _save_json_file(VOTES_FILE, all_votes)
                    summary = _compute_vote_summary(key, key_votes, user["id"])
                image_b64 = str(data.get("image_b64") or "")
                setup_data = data.get("setup") if isinstance(data.get("setup"), dict) else None
                alerted = False
                if next_is_take := (vote == "take"):
                    alerted = _maybe_trigger_discord_alert(summary, setup_data, image_b64)
                summary["discord_alert_triggered"] = alerted
                self._send_json(summary)
                return

            if parsed.path == "/api/flagged":
                data = self._read_json()
                raw = data.get("flagged", [])
                flagged = [str(k) for k in raw if isinstance(k, str) and "|" in k]
                fl_path, _, _ = _user_data_paths(user["id"] if user else None)
                with _FLAGGED_LOCK:
                    _save_json_file(fl_path, flagged)
                self._send_json({"ok": True, "flagged": flagged})
                return

            if parsed.path == "/api/journal":
                data = self._read_json()
                pair = str(data.get("pair") or "").strip().upper()
                if not pair:
                    raise ValueError("Pair is required")
                tf = str(data.get("tf") or "4h").strip()
                direction = str(data.get("direction") or "Long").strip()
                if direction not in ("Long", "Short"):
                    direction = "Long"
                outcome = str(data.get("outcome") or "Pending").strip()
                if outcome not in ("Win", "Loss", "Breakeven", "Pending"):
                    outcome = "Pending"
                entry_price = str(data.get("entry") or "").strip()
                r_mult = str(data.get("r_multiple") or "").strip()
                notes = str(data.get("notes") or "").strip()[:1000]
                image_b64 = str(data.get("image_b64") or "").strip()
                if len(image_b64) > 2_000_000:
                    raise ValueError("Screenshot is too large")
                trade_date = str(data.get("date") or datetime.now(timezone.utc).strftime("%Y-%m-%d")).strip()
                # Intentionally anonymous: never store user id, name, or email
                record = {
                    "id": secrets.token_hex(8),
                    "pair": pair,
                    "tf": tf,
                    "direction": direction,
                    "outcome": outcome,
                    "entry": entry_price,
                    "r_multiple": r_mult,
                    "notes": notes,
                    "date": trade_date,
                    "image_b64": image_b64,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
                with _JOURNAL_LOCK:
                    entries = _load_json_file(JOURNAL_FILE, [])
                    if not isinstance(entries, list):
                        entries = []
                    entries.insert(0, record)
                    _save_json_file(JOURNAL_FILE, entries[:300])
                if _gsheet_webhook_url():
                    threading.Thread(
                        target=_gsheet_post,
                        args=({
                            "action": "add",
                            "id": record["id"],
                            "date": record["date"],
                            "pair": record["pair"],
                            "tf": record["tf"],
                            "direction": record["direction"],
                            "r_multiple": record["r_multiple"],
                            "outcome": record["outcome"],
                            "notes": record["notes"],
                        },),
                        daemon=True,
                    ).start()
                self._send_json({"ok": True, "entry": record, "entries": entries[:300]})
                return

            if parsed.path == "/api/journal/delete":
                data = self._read_json()
                entry_id = str(data.get("id") or "").strip()
                if not entry_id:
                    raise ValueError("id is required")
                with _JOURNAL_LOCK:
                    entries = _load_json_file(JOURNAL_FILE, [])
                    if not isinstance(entries, list):
                        entries = []
                    entries = [e for e in entries if str(e.get("id") or "") != entry_id]
                    _save_json_file(JOURNAL_FILE, entries)
                if _gsheet_webhook_url():
                    threading.Thread(
                        target=_gsheet_post,
                        args=({"action": "delete", "id": entry_id},),
                        daemon=True,
                    ).start()
                self._send_json({"ok": True, "entries": entries})
                return

            if parsed.path == "/api/drawings":
                data = self._read_json()
                _, dr_path, _ = _user_data_paths(user["id"] if user else None)
                with _DRAWINGS_LOCK:
                    drawings = _load_json_file(dr_path, {})
                    if isinstance(data.get("drawings"), dict):
                        for k, v in data["drawings"].items():
                            if isinstance(k, str) and isinstance(v, list):
                                if v:
                                    drawings[k] = v
                                else:
                                    drawings.pop(k, None)
                    elif isinstance(data.get("key"), str) and isinstance(data.get("list"), list):
                        k = data["key"]
                        if data["list"]:
                            drawings[k] = data["list"]
                        else:
                            drawings.pop(k, None)
                    else:
                        raise ValueError("key+list or drawings dict required")
                    _save_json_file(dr_path, drawings)
                self._send_json({"ok": True, "drawings": drawings})
                return
        except Exception as exc:
            self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return

        self._send_json({"error": "Not found"}, HTTPStatus.NOT_FOUND)


def prewarm_cache() -> None:
    """Pre-warm all 24 pairs in background on startup so first clicks are instant."""
    with ThreadPoolExecutor(max_workers=6) as pool:
        for pair in fs.FOREX_PAIRS:
            pool.submit(_bg_refresh, pair, "1h")


def _send_discord_text(content: str) -> None:
    urls = _get_discord_webhook_urls()
    if not urls or not content:
        return
    body = json.dumps({"content": content}).encode("utf-8")
    for url in urls:
        try:
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": "application/json", "User-Agent": "4h-strategy-terminal/1.0"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=15):
                pass
        except Exception:
            continue


def _news_tz() -> timezone:
    try:
        offset_min = int(_load_env_var("NEWS_TZ_OFFSET_MIN") or "330")
    except ValueError:
        offset_min = 330
    return timezone(timedelta(minutes=offset_min))


def _check_and_send_news_alerts() -> None:
    if not _get_discord_webhook_urls():
        return
    tz = _news_tz()
    now_utc = datetime.now(timezone.utc)
    now_local = now_utc.astimezone(tz)
    now_ms = int(now_utc.timestamp() * 1000)
    today_str = now_local.strftime("%Y-%m-%d")

    events = _get_high_impact_news() or []

    with _DISCORD_LOCK:
        state = _load_json_file(DISCORD_NEWS_SENT_FILE, {})
        if not isinstance(state, dict):
            state = {}
        changed = False

        # 1) Daily morning digest at 7:00 AM local time (IST by default)
        if now_local.hour == 7 and now_local.minute < 15 and state.get("daily_date") != today_str:
            todays: list[tuple[int, str, str, str]] = []
            for ev in events:
                ts_ms = int(ev.get("ts_ms") or 0)
                if not ts_ms:
                    continue
                ev_dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone(tz)
                if ev_dt.strftime("%Y-%m-%d") == today_str:
                    todays.append((
                        ts_ms,
                        ev_dt.strftime("%I:%M %p"),
                        str(ev.get("country") or "").upper(),
                        str(ev.get("title") or "").strip(),
                    ))
            todays.sort(key=lambda x: x[0])
            header = f"**Daily High-Impact News — {now_local.strftime('%a, %d %b %Y')} (7:00 AM IST)**"
            if todays:
                rows = [f"• `{t}` — **{c}** · {title}" for _, t, c, title in todays]
                msg = header + "\n" + "\n".join(rows)
            else:
                msg = header + "\nNo High-Impact news scheduled for today."
            _send_discord_text(msg)
            state["daily_date"] = today_str
            changed = True

        # 2) Pre-news alert ~5 minutes before each High-Impact event
        alerted = state.get("alerted_events")
        if not isinstance(alerted, dict):
            alerted = {}
        # Prune alerts older than 2 days
        cutoff = time.time() - 2 * 86400
        alerted = {k: v for k, v in alerted.items() if float(v or 0) >= cutoff}

        for ev in events:
            ts_ms = int(ev.get("ts_ms") or 0)
            if not ts_ms:
                continue
            delta_sec = (ts_ms - now_ms) / 1000.0
            if 0 < delta_sec <= 330:
                country = str(ev.get("country") or "").upper()
                title = str(ev.get("title") or "").strip()
                ev_key = f"{country}|{title}|{ts_ms}"
                if ev_key in alerted:
                    continue
                ev_dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).astimezone(tz)
                mins_left = max(1, round(delta_sec / 60.0))
                msg = (
                    f"⚠️ **High-Impact News in {mins_left} min**\n"
                    f"**{country}** · {title} (`{ev_dt.strftime('%I:%M %p IST')}`)"
                )
                _send_discord_text(msg)
                alerted[ev_key] = time.time()
                changed = True

        if changed:
            state["alerted_events"] = alerted
            _save_json_file(DISCORD_NEWS_SENT_FILE, state)


def _news_alert_loop() -> None:
    while True:
        try:
            _check_and_send_news_alerts()
        except Exception:
            pass
        time.sleep(30)


def main() -> None:
    port = int(os.environ.get("PORT", "8765"))
    host = os.environ.get("HOST", "0.0.0.0" if "PORT" in os.environ else "127.0.0.1")
    threading.Thread(target=prewarm_cache, daemon=True).start()
    threading.Thread(target=_news_alert_loop, daemon=True).start()
    server = ThreadingHTTPServer((host, port), TerminalHandler)
    print(f"Forex Terminal running at http://{host}:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
        server.server_close()


if __name__ == "__main__":
    main()
