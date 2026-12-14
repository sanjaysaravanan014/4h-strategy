"""Multi-account MetaTrader 5 (MT5) Bridge for the Forex Terminal.

Polls the terminal's `/api/limits` endpoint and automatically places/cancels
Buy Limit and Sell Limit orders across all enabled MT5 accounts in
`mt5_accounts.json`.

Usage (Windows):
    pip install MetaTrader5
    python mt5_bridge.py
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
from pathlib import Path

try:
    import MetaTrader5 as mt5
except ImportError:
    mt5 = None

ROOT = Path(__file__).resolve().parent
ACCOUNTS_FILE = ROOT / "mt5_accounts.json"
EXAMPLE_FILE = ROOT / "mt5_accounts.example.json"
STATE_FILE = ROOT / "data" / "mt5_bridge_state.json"

TERMINAL_URL = os.environ.get("TERMINAL_URL", "https://fib-strategy.onrender.com").rstrip("/")
POLL_INTERVAL_SEC = float(os.environ.get("MT5_POLL_SEC", "3.0"))


def load_json(path: Path, default):
    if not path.exists():
        return default
    raw = path.read_text(encoding="utf-8").strip()
    if not raw:
        return default
    return json.loads(raw)


def save_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def fetch_limits() -> dict[str, dict]:
    url = f"{TERMINAL_URL}/api/limits"
    req = urllib.request.Request(url, headers={"User-Agent": "MT5Bridge/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    out: dict[str, dict] = {}
    for item in data.get("limits", []):
        k = item.get("key")
        if k:
            out[k] = item
    return out


def resolve_symbol(pair: str) -> str | None:
    """Find the broker's exact symbol name (handles suffixes like .r, m, .pro)."""
    base = pair.replace("/", "").upper()
    if mt5.symbol_select(base, True):
        return base
    for s in mt5.symbols_get() or []:
        name = s.name.upper()
        if name.startswith(base) and len(name) <= len(base) + 5:
            if mt5.symbol_select(s.name, True):
                return s.name
    return None


def normalize_volume(symbol: str, raw_vol: float) -> float:
    info = mt5.symbol_info(symbol)
    if not info:
        return max(0.01, round(raw_vol, 2))
    step = info.volume_step or 0.01
    vmin = info.volume_min or 0.01
    vmax = info.volume_max or 100.0
    vol = round(raw_vol / step) * step
    vol = max(vmin, min(vmax, vol))
    return round(vol, 4)


def connect_account(acc: dict) -> bool:
    kwargs = {}
    tpath = str(acc.get("terminal_path") or "").strip()
    if tpath:
        kwargs["path"] = tpath
    if not mt5.initialize(**kwargs):
        print(f"[MT5] initialize() failed for {acc.get('name')}: {mt5.last_error()}")
        return False
    if acc.get("use_active_terminal"):
        info = mt5.account_info()
        if info and (not acc.get("login") or int(info.login) == int(acc["login"])):
            return True
        print(f"[MT5] Active terminal login mismatch (expected {acc.get('login')}, got {info.login if info else 'None'})")
        return False
    login = int(acc["login"])
    ok = mt5.login(login=login, password=str(acc["password"]), server=str(acc["server"]))
    if not ok:
        print(f"[MT5] login() failed for {login} ({acc.get('server')}): {mt5.last_error()}")
        return False
    return True


def place_limit_order(acc: dict, limit: dict) -> int | None:
    pair = limit["pair"]
    symbol = resolve_symbol(pair)
    if not symbol:
        print(f"[MT5] Symbol not found for {pair} on {acc.get('name')}")
        return None

    setup = limit.get("setup") or {}
    direction = limit.get("direction") or setup.get("direction") or ""
    entry_level = float(limit.get("entry_level", 0.81))
    tp_000 = float(limit.get("tp_price") or setup.get("tp_000") or 0)
    sl_100 = float(limit.get("sl_price") or setup.get("sl_100") or 0)
    entry_price = float(limit.get("entry_price") or (tp_000 + entry_level * (sl_100 - tp_000)))

    info = mt5.symbol_info(symbol)
    digits = info.digits if info else (3 if pair.endswith("JPY") else 5)
    entry_price = round(entry_price, digits)
    sl_price = round(sl_100, digits)
    tp_price = round(tp_000, digits)

    fixed_lot = float(acc.get("fixed_lot") or 0)
    base_lot = float(limit.get("lot_size") or 0)
    if base_lot <= 0 and fixed_lot <= 0 and info:
        risk_amt = float(acc.get("risk_amount") or limit.get("risk_amount") or 50.0)
        tick_val = info.trade_tick_value or 0.0
        tick_size = info.trade_tick_size or info.point or 0.0
        sl_dist = abs(entry_price - sl_price)
        if risk_amt > 0 and tick_val > 0 and tick_size > 0 and sl_dist > 0:
            loss_per_lot = (sl_dist / tick_size) * tick_val
            if loss_per_lot > 0:
                base_lot = risk_amt / loss_per_lot
    if base_lot <= 0:
        base_lot = 0.01
    mult = float(acc.get("lot_multiplier") or 1.0)
    volume = normalize_volume(symbol, fixed_lot if fixed_lot > 0 else base_lot * mult)

    order_type = mt5.ORDER_TYPE_BUY_LIMIT if direction == "Long" else mt5.ORDER_TYPE_SELL_LIMIT
    request = {
        "action": mt5.TRADE_ACTION_PENDING,
        "symbol": symbol,
        "volume": volume,
        "type": order_type,
        "price": entry_price,
        "sl": sl_price,
        "tp": tp_price,
        "deviation": 20,
        "magic": 81075,
        "comment": f"FIB {limit.get('timeframe', '')} {entry_level}",
        "type_time": mt5.ORDER_TIME_GTC,
        "type_filling": mt5.ORDER_FILLING_RETURN,
    }
    res = mt5.order_send(request)
    if res is None or res.retcode != mt5.TRADE_RETCODE_DONE:
        err = res.comment if res else mt5.last_error()
        code = res.retcode if res else -1
        print(f"[MT5] Order failed on {acc.get('name')} ({symbol}): {code} {err}")
        return None
    print(f"[MT5] Placed {direction} Limit {symbol} {volume} lots @ {entry_price} (SL {sl_price}, TP {tp_price}) on {acc.get('name')} -> Ticket #{res.order}")
    return int(res.order)


def cancel_limit_order(acc: dict, ticket: int) -> bool:
    request = {"action": mt5.TRADE_ACTION_REMOVE, "order": int(ticket)}
    res = mt5.order_send(request)
    if res is None or res.retcode != mt5.TRADE_RETCODE_DONE:
        err = res.comment if res else mt5.last_error()
        print(f"[MT5] Cancel #{ticket} on {acc.get('name')} skipped/failed: {err}")
        return False
    print(f"[MT5] Cancelled Ticket #{ticket} on {acc.get('name')}")
    return True


def sync_once(accounts: list[dict], state: dict) -> None:
    limits = fetch_limits()
    orders_map: dict[str, dict[str, int]] = state.setdefault("orders", {})

    for acc in accounts:
        if not acc.get("enabled", True):
            continue
        acc_key = str(acc["login"])
        acc_orders = orders_map.setdefault(acc_key, {})

        to_place = [k for k in limits if k not in acc_orders]
        to_cancel = [k for k in acc_orders if k not in limits]
        if not to_place and not to_cancel:
            continue

        if not connect_account(acc):
            continue

        for k in to_place:
            ticket = place_limit_order(acc, limits[k])
            if ticket:
                acc_orders[k] = ticket
                save_json(STATE_FILE, state)

        for k in to_cancel:
            ticket = acc_orders.pop(k)
            cancel_limit_order(acc, ticket)
            save_json(STATE_FILE, state)


def main() -> None:
    if mt5 is None:
        print("MetaTrader5 package not installed. Run: pip install MetaTrader5")
        sys.exit(1)

    if not ACCOUNTS_FILE.exists():
        if EXAMPLE_FILE.exists():
            ACCOUNTS_FILE.write_text(EXAMPLE_FILE.read_text(encoding="utf-8"), encoding="utf-8")
        print(f"Created {ACCOUNTS_FILE.name}. Fill in your MT5 login/password/server(s) and re-run.")
        return

    accounts = load_json(ACCOUNTS_FILE, [])
    enabled = [a for a in accounts if a.get("enabled", True)]
    if not enabled:
        print("No enabled accounts found in mt5_accounts.json.")
        return

    print(f"[MT5 Bridge] Polling {TERMINAL_URL}/api/limits every {POLL_INTERVAL_SEC}s for {len(enabled)} account(s)...")
    state = load_json(STATE_FILE, {"orders": {}})
    while True:
        try:
            sync_once(enabled, state)
        except KeyboardInterrupt:
            print("\n[MT5 Bridge] Stopped.")
            break
        except Exception as exc:
            print(f"[MT5 Bridge] Error: {exc}")
        time.sleep(POLL_INTERVAL_SEC)


if __name__ == "__main__":
    main()
