import asyncio
import base64
import json
import logging
import math
import os
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, time as dtime
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# ===================== Configuration =====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

IST = ZoneInfo("Asia/Kolkata")
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
STATIC_DIR = Path(os.getenv("STATIC_DIR", "/app/static"))
TICKERS_FILE = Path(os.getenv("TICKERS_FILE", str(DATA_DIR / "tickers.json")))
TREND_FILE = Path(os.getenv("TREND_FILE", str(DATA_DIR / "market_trend.json")))

MQTT_BROKER = os.getenv("MQTT_BROKER", "192.168.0.176")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "env/nicla")
ENV_STALE_SEC = int(os.getenv("ENV_STALE_SEC", "60"))

# Nicla Sense Env self-heating calibration
NICLA_TEMP_OFFSET_C = float(os.getenv("NICLA_TEMP_OFFSET_C", "-2.8"))
NICLA_COMPENSATE_RH = os.getenv("NICLA_COMPENSATE_RH", "true").lower() in ("1", "true", "yes")

WEATHER_LAT = float(os.getenv("WEATHER_LAT", "10.1745"))
WEATHER_LON = float(os.getenv("WEATHER_LON", "76.2248"))
WEATHER_LABEL = os.getenv("WEATHER_LABEL", "CHENDAMANGALAM")
WEATHER_INTERVAL_SEC = int(os.getenv("WEATHER_INTERVAL_SEC", "600"))

MAX_TICKERS = 5

DEFAULT_TICKERS: List[Dict[str, str]] = [
    {"symbol": "SEDEMAC.NS", "label": "SEDEMAC"},
    {"symbol": "SHAILY.NS", "label": "SHAILY"},
    {"symbol": "DATAPATTNS.NS", "label": "DATAPATTNS"},
    {"symbol": "^NSEI", "label": "NIFTY 50"},
    {"symbol": "^BSESN", "label": "SENSEX"},
]

TREND_META = {
    "Confirmed Uptrend": {
        "color": "#22C55E",
        "light_color": "#16A34A",
        "bg": "#ECFDF3",
        "hint": "Best time to buy breakouts",
        "idx": 3,
    },
    "Uptrend Under Pressure": {
        "color": "#F59E0B",
        "light_color": "#D97706",
        "bg": "#FFFBEB",
        "hint": "Distribution days rising; caution",
        "idx": 2,
    },
    "Rally Attempt": {
        "color": "#38BDF8",
        "light_color": "#0284C7",
        "bg": "#EEF2FF",
        "hint": "Wait for follow-through day",
        "idx": 1,
    },
    "Market in Correction": {
        "color": "#F87171",
        "light_color": "#DC2626",
        "bg": "#FDF2F8",
        "hint": "Avoid fresh buys; preserve capital",
        "idx": 0,
    },
}

DEFAULT_TREND: dict = {
    "status": "Confirmed Uptrend",
    "dist_days": 0,
    "note": "",
    "updated_at": "",
}

WMO_CODES = {
    0: ("Clear", "sun"),
    1: ("Mainly Clear", "sun"),
    2: ("Partly Cloudy", "partly"),
    3: ("Overcast", "cloud"),
    45: ("Fog", "cloud"),
    48: ("Rime Fog", "cloud"),
    51: ("Light Drizzle", "rain"),
    53: ("Drizzle", "rain"),
    55: ("Heavy Drizzle", "rain"),
    61: ("Overcast · Light Rain", "rain"),
    63: ("Overcast · Rain", "rain"),
    65: ("Heavy Rain", "rain"),
    80: ("Rain Showers", "rain"),
    81: ("Mod. Showers", "rain"),
    82: ("Heavy Showers", "rain"),
    95: ("Thunderstorm", "storm"),
    96: ("Storm + Hail", "storm"),
    99: ("Severe Storm", "storm"),
}

# Offline-safe inline SVG favicon (data analysis chart motif) until /static/data-analysis.png is placed on disk
_INLINE_FAVICON_SVG = (
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'>"
    "<rect width='64' height='64' rx='14' fill='#0F1520'/>"
    "<rect x='12' y='36' width='9' height='16' rx='2' fill='#38BDF8'/>"
    "<rect x='27.5' y='24' width='9' height='28' rx='2' fill='#22C55E'/>"
    "<rect x='43' y='14' width='9' height='38' rx='2' fill='#F59E0B'/>"
    "</svg>"
)
INLINE_FAVICON_DATA_URI = "data:image/svg+xml;base64," + base64.b64encode(
    _INLINE_FAVICON_SVG.encode("utf-8")
).decode("ascii")

# ===================== Global State =====================
quotes_cache: Dict[str, dict] = {}
last_updated: str = ""

env_cache: dict = {
    "temp": 0.0,
    "humidity": 0.0,
    "raw_temp": 0.0,
    "raw_humidity": 0.0,
    "temp_offset_c": NICLA_TEMP_OFFSET_C,
    "compensate_rh": NICLA_COMPENSATE_RH,
    "iaq": 0,
    "tvoc": 0,
    "eco2": 0,
    "last_updated": "",
    "valid": False,
}
last_env_ts: float = 0.0
env_history: deque = deque(maxlen=720)

weather_cache: dict = {
    "location": WEATHER_LABEL,
    "temp": 0.0,
    "humidity": 0,
    "wind_kmh": 0.0,
    "wind_dir": "--",
    "precip_mm": 0.0,
    "code": 0,
    "condition": "Loading...",
    "icon": "partly",
    "is_day": True,
    "last_updated": "",
    "valid": False,
}


# ===================== Pydantic Models =====================
class TickerItem(BaseModel):
    symbol: str = Field(..., min_length=1, max_length=32)
    label: str = Field(..., min_length=1, max_length=20)


class MarketTrendIn(BaseModel):
    status: str
    dist_days: int = Field(0, ge=0, le=20)
    note: str = Field("", max_length=60)


class AdminConfigIn(BaseModel):
    tickers: List[TickerItem]
    trend: MarketTrendIn


# ===================== Helpers =====================
def calibrate_nicla_env(
    raw_temp_c: float,
    raw_rh: float,
    temp_offset_c: float = NICLA_TEMP_OFFSET_C,
    compensate_rh: bool = NICLA_COMPENSATE_RH,
) -> tuple[float, float]:
    """Apply PCB self-heating temperature offset and optionally preserve dew point for RH."""
    corr_temp = round(raw_temp_c + temp_offset_c, 1)
    if not compensate_rh:
        return corr_temp, round(raw_rh, 1)

    # Magnus formula to keep partial vapor pressure constant across the temperature offset
    a, b = 17.625, 243.04
    rh_clamped = min(100.0, max(1.0, raw_rh))
    gamma_raw = math.log(rh_clamped / 100.0) + (a * raw_temp_c) / (b + raw_temp_c)
    dew_point = (b * gamma_raw) / (a - gamma_raw)
    gamma_corr = (a * dew_point) / (b + dew_point)
    corr_rh = min(
        100.0,
        max(0.0, 100.0 * math.exp(gamma_corr - (a * corr_temp) / (b + corr_temp))),
    )
    return corr_temp, round(corr_rh, 1)


def deg_to_compass(deg: float) -> str:
    dirs = [
        "N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
        "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW",
    ]
    return dirs[int((deg + 11.25) / 22.5) % 16]


def is_market_open() -> bool:
    """NSE/BSE regular session: Mon–Fri, 09:15–15:30 IST."""
    now = datetime.now(IST)
    if now.weekday() >= 5:
        return False
    current_t = now.time()
    return dtime(9, 15) <= current_t <= dtime(15, 30)


def load_tickers() -> List[Dict[str, str]]:
    if TICKERS_FILE.exists():
        try:
            data = json.loads(TICKERS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list) and data:
                return data[:MAX_TICKERS]
        except Exception as exc:
            logging.warning(f"Failed to read {TICKERS_FILE}, using defaults: {exc}")
    return DEFAULT_TICKERS


def save_tickers(tickers: List[Dict[str, str]]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    TICKERS_FILE.write_text(json.dumps(tickers[:MAX_TICKERS], indent=2), encoding="utf-8")


def load_trend() -> dict:
    base = DEFAULT_TREND.copy()
    if TREND_FILE.exists():
        try:
            data = json.loads(TREND_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                base.update(data)
        except Exception as exc:
            logging.warning(f"Failed to read {TREND_FILE}, using defaults: {exc}")
    if base["status"] not in TREND_META:
        base["status"] = "Confirmed Uptrend"
    meta = TREND_META[base["status"]]
    return {**base, **meta}


def save_trend(trend: MarketTrendIn) -> dict:
    if trend.status not in TREND_META:
        raise HTTPException(status_code=400, detail="Invalid market trend status")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "status": trend.status,
        "dist_days": trend.dist_days,
        "note": trend.note.strip(),
        "updated_at": datetime.now(IST).strftime("%Y-%m-%d %H:%M IST"),
    }
    TREND_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return load_trend()


def compute_env_deltas() -> dict:
    history_snap = list(env_history)
    if not history_snap:
        return {"temp_delta": None, "hum_delta": None, "ref_label": ""}
    now_ts = time.time()
    target_ts = now_ts - 3600
    ref = min(history_snap, key=lambda x: abs(x[0] - target_ts))
    age_min = max(1, int((now_ts - ref[0]) / 60))
    if age_min < 2:
        return {"temp_delta": None, "hum_delta": None, "ref_label": ""}
    label = "vs 1h ago" if age_min >= 50 else f"vs {age_min}m ago"
    return {
        "temp_delta": round(env_cache["temp"] - ref[1], 1),
        "hum_delta": round(env_cache["humidity"] - ref[2], 1),
        "ref_label": label,
    }


def downsample(points: List[float], target: int = 38) -> List[float]:
    if len(points) <= target:
        return [round(p, 2) for p in points]
    step = (len(points) - 1) / (target - 1)
    return [round(points[int(round(i * step))], 2) for i in range(target)]


def _favicon_href() -> str:
    icon_path = STATIC_DIR / "data-analysis.png"
    if icon_path.exists():
        return "/static/data-analysis.png"
    return INLINE_FAVICON_DATA_URI


# ===================== Yahoo Finance Polling =====================
async def fetch_one(client: httpx.AsyncClient, symbol: str, label: str) -> dict:
    encoded = quote(symbol, safe="")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{encoded}?interval=5m&range=1d"
    headers = {"User-Agent": "Mozilla/5.0 (TickerBoard/1.0)"}

    for attempt in range(2):
        try:
            resp = await client.get(url, headers=headers, timeout=10.0)
            resp.raise_for_status()
            res = resp.json()["chart"]["result"][0]
            meta = res["meta"]

            price = float(meta.get("regularMarketPrice", 0.0))
            prev_close = float(
                meta.get("chartPreviousClose") or meta.get("previousClose") or 0.0
            )
            day_low = float(meta.get("regularMarketDayLow") or price)
            day_high = float(meta.get("regularMarketDayHigh") or price)

            raw_closes = (
                res.get("indicators", {})
                .get("quote", [{}])[0]
                .get("close", [])
            )
            closes = [float(c) for c in raw_closes if c is not None]
            spark = downsample(closes, 38) if closes else []

            if closes:
                day_low = min(day_low, min(closes))
                day_high = max(day_high, max(closes))

            change = price - prev_close if prev_close else 0.0
            pct = (change / prev_close) * 100.0 if prev_close else 0.0

            if price > 0:
                return {
                    "symbol": symbol,
                    "label": label,
                    "price": round(price, 2),
                    "prev_close": round(prev_close, 2),
                    "day_low": round(day_low, 2),
                    "day_high": round(day_high, 2),
                    "change": round(change, 2),
                    "pct_change": round(pct, 2),
                    "spark": spark,
                    "valid": True,
                }
        except Exception as exc:
            logging.warning(f"Fetch failed for {symbol} (attempt {attempt + 1}): {exc}")
            await asyncio.sleep(0.5)

    if symbol in quotes_cache and quotes_cache[symbol].get("valid"):
        cached = quotes_cache[symbol].copy()
        cached["label"] = label
        return cached

    return {
        "symbol": symbol,
        "label": label,
        "price": 0.0,
        "prev_close": 0.0,
        "day_low": 0.0,
        "day_high": 0.0,
        "change": 0.0,
        "pct_change": 0.0,
        "spark": [],
        "valid": False,
    }


async def refresh_all_quotes() -> None:
    global last_updated
    tickers = load_tickers()
    async with httpx.AsyncClient() as client:
        for t in tickers:
            result = await fetch_one(client, t["symbol"], t["label"])
            quotes_cache[result["symbol"]] = result
            await asyncio.sleep(0.25)

    last_updated = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
    logging.info(f"Updated {len(tickers)} tickers at {last_updated}")


async def quote_scheduler() -> None:
    while True:
        try:
            await refresh_all_quotes()
        except Exception as exc:
            logging.error(f"Error in quote_scheduler: {exc}")

        interval = 30 if is_market_open() else 300
        await asyncio.sleep(interval)


# ===================== Chendamangalam Weather Polling (Open-Meteo) =====================
async def refresh_weather() -> None:
    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={WEATHER_LAT}&longitude={WEATHER_LON}"
        f"&current=temperature_2m,relative_humidity_2m,precipitation,is_day,"
        f"weather_code,wind_speed_10m,wind_direction_10m"
        f"&timezone=Asia%2FKolkata"
    )
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(url, timeout=10.0)
            resp.raise_for_status()
            cur = resp.json().get("current", {})

        code = int(cur.get("weather_code", 0))
        condition, icon = WMO_CODES.get(code, ("Partly Cloudy", "partly"))
        weather_cache["temp"] = round(float(cur.get("temperature_2m", 0.0)), 1)
        weather_cache["humidity"] = int(round(float(cur.get("relative_humidity_2m", 0))))
        weather_cache["wind_kmh"] = round(float(cur.get("wind_speed_10m", 0.0)), 1)
        weather_cache["wind_dir"] = deg_to_compass(float(cur.get("wind_direction_10m", 0.0)))
        weather_cache["precip_mm"] = round(float(cur.get("precipitation", 0.0)), 1)
        weather_cache["code"] = code
        weather_cache["condition"] = condition
        weather_cache["icon"] = icon
        weather_cache["is_day"] = bool(cur.get("is_day", 1))
        weather_cache["last_updated"] = datetime.now(IST).strftime("%H:%M IST")
        weather_cache["valid"] = True
        logging.info(f"Updated {WEATHER_LABEL} weather: {weather_cache['temp']}°C, {condition}")
    except Exception as exc:
        logging.warning(f"Weather fetch failed for {WEATHER_LABEL}: {exc}")


async def weather_scheduler() -> None:
    while True:
        await refresh_weather()
        await asyncio.sleep(WEATHER_INTERVAL_SEC)


# ===================== MQTT Listener (Nicla Sense Env) =====================
def _on_mqtt_connect(client, userdata, flags, rc):
    if rc == 0:
        logging.info(f"MQTT connected to {MQTT_BROKER}:{MQTT_PORT}, subscribing to {MQTT_TOPIC}")
        client.subscribe(MQTT_TOPIC)
    else:
        logging.error(f"MQTT connect failed with rc={rc}")


def _on_mqtt_message(client, userdata, msg):
    global last_env_ts
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        raw_temp = float(payload.get("temp", payload.get("temperature", env_cache["raw_temp"])))
        raw_hum = float(payload.get("humidity", payload.get("hum", env_cache["raw_humidity"])))

        corr_temp, corr_hum = calibrate_nicla_env(
            raw_temp, raw_hum, NICLA_TEMP_OFFSET_C, NICLA_COMPENSATE_RH
        )

        env_cache["raw_temp"] = round(raw_temp, 1)
        env_cache["raw_humidity"] = round(raw_hum, 1)
        env_cache["temp"] = corr_temp
        env_cache["humidity"] = corr_hum
        env_cache["temp_offset_c"] = NICLA_TEMP_OFFSET_C
        env_cache["compensate_rh"] = NICLA_COMPENSATE_RH
        env_cache["iaq"] = int(float(payload.get("iaq", payload.get("indoor_air_quality", env_cache["iaq"]))))
        env_cache["tvoc"] = int(float(payload.get("tvoc", payload.get("voc", env_cache["tvoc"]))))
        env_cache["eco2"] = int(float(payload.get("eco2", payload.get("co2", env_cache["eco2"]))))
        env_cache["last_updated"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        env_cache["valid"] = True
        now_ts = time.time()
        last_env_ts = now_ts
        if not env_history or (now_ts - env_history[-1][0]) >= 30:
            env_history.append((now_ts, corr_temp, corr_hum))
    except Exception as exc:
        logging.warning(f"MQTT parse error on {msg.topic}: {exc}")


def start_mqtt_loop() -> None:
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
    else:
        client = mqtt.Client()
    client.on_connect = _on_mqtt_connect
    client.on_message = _on_mqtt_message
    while True:
        try:
            client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
            client.loop_forever()
        except Exception as exc:
            logging.error(f"MQTT connection error ({MQTT_BROKER}:{MQTT_PORT}): {exc}")
            time.sleep(5)


# ===================== FastAPI Lifespan & API Routes =====================
@asynccontextmanager
async def lifespan(app: FastAPI):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    mqtt_thread = threading.Thread(target=start_mqtt_loop, daemon=True)
    mqtt_thread.start()
    poll_task = asyncio.create_task(quote_scheduler())
    weather_task = asyncio.create_task(weather_scheduler())
    try:
        yield
    finally:
        poll_task.cancel()
        weather_task.cancel()


app = FastAPI(title="Mirage Market & Env Pulse", lifespan=lifespan)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "market_open": is_market_open(),
        "quotes_cached": len(quotes_cache),
        "env_valid": env_cache["valid"],
        "weather_valid": weather_cache["valid"],
    }


@app.get("/api/quotes")
async def get_quotes():
    tickers = load_tickers()
    ordered_quotes = []
    for t in tickers:
        sym = t["symbol"]
        if sym in quotes_cache:
            q = quotes_cache[sym].copy()
            q["label"] = t["label"]
            ordered_quotes.append(q)
        else:
            ordered_quotes.append(
                {
                    "symbol": sym,
                    "label": t["label"],
                    "price": 0.0,
                    "prev_close": 0.0,
                    "day_low": 0.0,
                    "day_high": 0.0,
                    "change": 0.0,
                    "pct_change": 0.0,
                    "spark": [],
                    "valid": False,
                }
            )
    return JSONResponse(
        {
            "market_open": is_market_open(),
            "last_updated": last_updated,
            "trend": load_trend(),
            "quotes": ordered_quotes,
        }
    )


@app.get("/api/env")
async def get_env():
    age_sec = int(time.time() - last_env_ts) if last_env_ts > 0 else -1
    stale = (age_sec < 0) or (age_sec > ENV_STALE_SEC)
    deltas = compute_env_deltas()
    return JSONResponse({**env_cache, "age_sec": age_sec, "stale": stale, **deltas})


@app.get("/api/weather")
async def get_weather():
    return JSONResponse(weather_cache)


@app.get("/api/trend")
async def get_trend():
    return JSONResponse(load_trend())


@app.get("/api/admin/config")
async def get_admin_config():
    return JSONResponse(
        {
            "tickers": load_tickers(),
            "trend": load_trend(),
            "statuses": list(TREND_META.keys()),
            "last_updated": last_updated,
            "env": env_cache,
            "weather": weather_cache,
            "market_open": is_market_open(),
        }
    )


@app.post("/api/admin/config")
async def update_admin_config(payload: AdminConfigIn):
    if len(payload.tickers) == 0 or len(payload.tickers) > MAX_TICKERS:
        raise HTTPException(
            status_code=400, detail=f"Provide between 1 and {MAX_TICKERS} tickers."
        )
    cleaned = [
        {"symbol": t.symbol.strip().upper(), "label": t.label.strip().upper()}
        for t in payload.tickers
    ]
    save_tickers(cleaned)
    saved_trend = save_trend(payload.trend)
    await refresh_all_quotes()
    return JSONResponse(
        {
            "ok": True,
            "tickers": cleaned,
            "trend": saved_trend,
            "last_updated": last_updated,
        }
    )


@app.post("/api/admin/refresh")
async def force_refresh():
    await refresh_all_quotes()
    await refresh_weather()
    return JSONResponse({"ok": True, "last_updated": last_updated})


# ===================== Kiosk View (/kiosk) =====================
@app.get("/kiosk", response_class=HTMLResponse)
def kiosk_view():
    icon_href = _favicon_href()
    icon_type = ' type="image/png"' if icon_href.startswith("/static/") else ' type="image/svg+xml"'
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Mirage Market &amp; Env Pulse — Live Ticker &amp; Telemetry</title>
<link rel="icon"{icon_type} href="{icon_href}">
<link rel="shortcut icon" href="{icon_href}">
<style>
  :root {{
    --pos: #16A34A;
    --neg: #DC2626;
    --amber: #D97706;
    --blue: #0284C7;
    --bg: #EEF2F7;
    --panel: #E3E9F2;
    --card: #FFFFFF;
    --card-border: #CBD5E1;
    --chip-bg: #F1F5F9;
    --track: #CBD5E1;
    --text: #0F172A;
    --muted: #475569;
    --btn-bg: rgba(15, 23, 42, 0.06);
  }}
  [data-theme="dark"] {{
    --pos: #22C55E;
    --neg: #F87171;
    --amber: #F59E0B;
    --blue: #38BDF8;
    --bg: #090D14;
    --panel: #0F1520;
    --card: #141C2A;
    --card-border: #233044;
    --chip-bg: #1B2536;
    --track: #233044;
    --text: #F1F5F9;
    --muted: #8B9BB4;
    --btn-bg: rgba(255, 255, 255, 0.07);
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    font-family: "Google Sans", "Roboto", system-ui, -apple-system, sans-serif;
    font-variant-numeric: tabular-nums;
    background: var(--bg);
    color: var(--text);
    height: 100vh;
    padding: 16px;
    overflow: hidden;
    cursor: none;
  }}
  .board {{
    height: 100%;
    display: grid;
    grid-template-columns: 1.85fr 1fr;
    gap: 16px;
  }}
  .panel {{
    background: var(--panel);
    border: 1px solid var(--card-border);
    border-radius: 20px;
    padding: 16px 18px;
    display: flex;
    flex-direction: column;
    gap: 12px;
    min-height: 0;
  }}
  .panel-hdr {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-size: 0.92rem;
    font-weight: 600;
    color: var(--muted);
    letter-spacing: 0.06em;
    height: 26px;
  }}
  .hdr-title {{
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }}
  .hdr-right {{
    display: flex;
    align-items: center;
    gap: 12px;
  }}
  .clock {{
    font-size: 0.92rem;
    color: var(--text);
    font-weight: 500;
  }}
  .theme-btn {{
    background: var(--btn-bg);
    color: var(--text);
    border: 1px solid var(--card-border);
    border-radius: 9999px;
    padding: 3px 10px;
    font-family: inherit;
    font-size: 0.7rem;
    font-weight: 600;
    cursor: pointer;
  }}
  .live-pill {{
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 0.8rem;
    font-weight: 600;
    color: var(--pos);
  }}
  .live-dot {{
    width: 8px;
    height: 8px;
    border-radius: 9999px;
    background: var(--pos);
  }}
  .stale-pill {{
    background: rgba(245, 158, 11, 0.16);
    color: var(--amber);
    border: 1px solid rgba(245, 158, 11, 0.45);
    border-radius: 9999px;
    padding: 3px 10px;
    font-size: 0.72rem;
    font-weight: 600;
  }}

  /* ===== Left Panel: 65% Width 2x3 Grid ===== */
  .stocks-grid {{
    flex: 1;
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    grid-template-rows: repeat(3, 1fr);
    gap: 12px;
    min-height: 0;
  }}
  .stock-card {{
    background: var(--card);
    border: 1px solid var(--card-border);
    border-radius: 16px;
    padding: 14px 18px 12px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 0;
  }}
  .stock-top {{
    display: flex;
    justify-content: space-between;
    align-items: flex-end;
    gap: 8px;
  }}
  .stock-lbl {{
    font-size: 0.88rem;
    font-weight: 600;
    color: var(--muted);
    letter-spacing: 0.04em;
  }}
  .stock-price {{
    font-size: clamp(1.75rem, 2.35vw, 2.3rem);
    font-weight: 700;
    color: var(--text);
    line-height: 1.05;
    margin-top: 2px;
  }}
  .stock-chg {{
    font-size: 0.88rem;
    font-weight: 600;
    text-align: right;
    white-space: nowrap;
  }}
  .spark-wrap {{
    flex: 1;
    min-height: 44px;
    margin: 6px 0 4px;
  }}
  .range-row {{
    display: flex;
    align-items: center;
    gap: 10px;
    font-size: 0.76rem;
    color: var(--muted);
  }}
  .range-track {{
    flex: 1;
    height: 4px;
    background: var(--track);
    border-radius: 9999px;
    position: relative;
  }}
  .range-fill {{
    position: absolute;
    left: 0;
    top: 0;
    height: 100%;
    border-radius: 9999px;
  }}
  .range-dot {{
    position: absolute;
    top: 50%;
    transform: translate(-50%, -50%);
    width: 11px;
    height: 11px;
    border-radius: 9999px;
    border: 2px solid var(--card);
  }}

  /* Market Trend Hero Card */
  .trend-card {{
    background: var(--card);
    border: 1.5px solid var(--pos);
    border-radius: 16px;
    padding: 16px 18px 14px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 0;
  }}
  .trend-top {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    flex: 1;
  }}
  .trend-title {{
    font-size: 0.82rem;
    font-weight: 600;
    color: var(--muted);
    letter-spacing: 0.05em;
  }}
  .trend-main {{
    font-size: clamp(1.4rem, 1.8vw, 1.8rem);
    font-weight: 700;
    line-height: 1.15;
    margin-top: 4px;
  }}
  .dist-label {{
    font-size: 0.74rem;
    font-weight: 600;
    color: var(--muted);
    letter-spacing: 0.04em;
    margin-top: 10px;
  }}
  .dist-pips {{
    display: flex;
    gap: 6px;
    align-items: center;
    margin-top: 6px;
  }}
  .dist-pip {{
    width: 10px;
    height: 10px;
    border-radius: 9999px;
    background: var(--track);
    border: 1px solid var(--card-border);
  }}
  .trend-pills {{
    display: flex;
    gap: 7px;
    flex-wrap: nowrap;
    margin-top: 6px;
  }}
  .trend-pill {{
    font-size: 0.72rem;
    font-weight: 600;
    padding: 5px 11px;
    border-radius: 9999px;
    background: var(--chip-bg);
    border: 1px solid var(--card-border);
    color: var(--muted);
    white-space: nowrap;
  }}
  .trend-pill.active {{
    border-color: transparent;
    font-weight: 700;
  }}
  .trend-note {{
    font-size: 0.78rem;
    color: var(--muted);
    margin-top: 7px;
  }}

  /* ===== Right Panel: 35% Width Env Stack ===== */
  .env-stack {{
    flex: 1;
    display: flex;
    flex-direction: column;
    gap: 12px;
    min-height: 0;
  }}
  .env-wide {{
    flex: 0.92;
    background: var(--card);
    border: 1px solid var(--card-border);
    border-radius: 16px;
    padding: 14px 16px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 16px;
    min-height: 0;
  }}
  .env-wide-left {{
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    gap: 4px;
    min-width: 118px;
  }}
  .env-wide-right {{
    flex: 1;
    display: flex;
    flex-direction: column;
    align-items: flex-end;
    justify-content: center;
    gap: 12px;
  }}
  .env-wide-top {{
    display: flex;
    justify-content: space-between;
    align-items: center;
  }}
  .env-name {{
    font-size: 0.78rem;
    font-weight: 600;
    color: var(--muted);
    letter-spacing: 0.04em;
  }}
  .env-badge {{
    font-size: 0.68rem;
    font-weight: 700;
    padding: 3px 10px;
    border-radius: 9999px;
    border: 1px solid;
  }}
  .env-val {{
    font-size: clamp(1.7rem, 2.2vw, 2.15rem);
    font-weight: 700;
    line-height: 1.05;
  }}
  .env-unit {{
    font-size: 0.95rem;
    color: var(--muted);
    margin-left: 3px;
  }}
  .gauge-track {{
    width: 100%;
    height: 8px;
    border-radius: 9999px;
    background: var(--track);
    position: relative;
  }}
  .gauge-fill {{
    height: 100%;
    border-radius: 9999px;
  }}
  .gauge-marker {{
    position: absolute;
    top: 50%;
    transform: translate(-50%, -50%);
    width: 6px;
    height: 16px;
    border-radius: 3px;
    background: var(--text);
    box-shadow: 0 0 0 2px var(--card);
  }}
  .env-foot {{
    font-size: 0.75rem;
    color: var(--muted);
  }}
  .env-pair {{
    flex: 1.0;
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 12px;
    min-height: 0;
  }}
  .env-mini {{
    background: var(--card);
    border: 1px solid var(--card-border);
    border-radius: 16px;
    padding: 13px 15px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 0;
  }}
  .env-stale {{
    opacity: 0.55;
    filter: grayscale(0.35);
  }}

  /* Material 3 Weather Card */
  .weather-card {{
    flex: 1.65;
    background: var(--card);
    border: 1px solid var(--card-border);
    border-radius: 16px;
    padding: 15px 18px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 0;
  }}
  .weather-hdr {{
    font-size: 0.8rem;
    font-weight: 600;
    color: var(--muted);
    letter-spacing: 0.04em;
    display: flex;
    justify-content: space-between;
  }}
  .weather-main {{
    display: flex;
    align-items: center;
    gap: 18px;
  }}
  .weather-icon {{
    width: 74px;
    height: 74px;
    flex-shrink: 0;
  }}
  .weather-temp {{
    font-size: clamp(2.15rem, 2.75vw, 2.75rem);
    font-weight: 700;
    line-height: 1.02;
  }}
  .weather-cond {{
    font-size: 0.92rem;
    color: var(--muted);
    margin-top: 4px;
  }}
  .weather-chips {{
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 8px;
  }}
  .w-chip {{
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    font-size: 0.75rem;
    font-weight: 500;
    padding: 6px 8px;
    border-radius: 9999px;
    background: var(--chip-bg);
    border: 1px solid var(--card-border);
    color: var(--text);
    white-space: nowrap;
  }}
  .weather-cmp {{
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 0.8rem;
    font-weight: 500;
    color: var(--text);
    background: var(--chip-bg);
    border: 1px solid var(--card-border);
    border-radius: 12px;
    padding: 9px 12px;
  }}

  /* Subtle M3 Weather Animations */
  @keyframes w-float {{
    0%, 100% {{ transform: translateX(0); }}
    50% {{ transform: translateX(3px); }}
  }}
  @keyframes w-rain {{
    0% {{ transform: translateY(-2px); opacity: 0.25; }}
    50% {{ opacity: 1; }}
    100% {{ transform: translateY(3px); opacity: 0.25; }}
  }}
  @keyframes w-pulse {{
    0%, 100% {{ transform: scale(1); opacity: 0.22; }}
    50% {{ transform: scale(1.1); opacity: 0.38; }}
  }}
  .w-cloud {{ animation: w-float 4.5s ease-in-out infinite; }}
  .w-drop {{ animation: w-rain 1.4s ease-in-out infinite; }}
  .w-drop-2 {{ animation: w-rain 1.4s ease-in-out 0.45s infinite; }}
  .w-halo {{ transform-origin: 32px 32px; animation: w-pulse 4s ease-in-out infinite; }}
</style>
</head>
<body>
  <div class="board">
    <!-- Left Panel: Markets (65%) -->
    <section class="panel">
      <div class="panel-hdr">
        <span class="hdr-title">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polyline points="22 7 13.5 15.5 8.5 10.5 2 17"/><polyline points="16 7 22 7 22 13"/></svg>
          <span>MARKETS</span>
        </span>
        <div class="hdr-right">
          <button id="theme-toggle" class="theme-btn" onclick="toggleTheme()">LIGHT</button>
          <span id="clock" class="clock">--:--:-- IST</span>
        </div>
      </div>
      <div id="stocks" class="stocks-grid"></div>
    </section>

    <!-- Right Panel: Nicla Sense Env + Weather (35%) -->
    <section class="panel">
      <div class="panel-hdr">
        <span class="hdr-title">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M11 20A7 7 0 0 1 9.8 6.1C15.5 5 17 4.48 19 2c1 2 2 4.18 2 8 0 5.5-4.78 10-10 10Z"/><path d="M2 21c0-3 1.85-5.36 5.08-6C9.5 14.52 12 13 13 12"/></svg>
          <span>NICLA SENSE ENV</span>
        </span>
        <span id="env-status"></span>
      </div>
      <div class="env-stack">
        <div id="env-area" style="display:flex;flex-direction:column;gap:12px;flex:2.84;min-height:0;"></div>
        <div id="weather-card" class="weather-card"></div>
      </div>
    </section>
  </div>

<script>
let lastIndoorTemp = null;
let lastWeather = null;

function esc(s) {{
  return String(s ?? '').replace(/[&<>"']/g, c => ({{
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }}[c]));
}}

function applyTheme(theme) {{
  document.documentElement.setAttribute('data-theme', theme);
  localStorage.setItem('kiosk_theme', theme);
  const btn = document.getElementById('theme-toggle');
  if (btn) btn.textContent = theme === 'dark' ? 'LIGHT' : 'DARK';
}}

function toggleTheme() {{
  const current = document.documentElement.getAttribute('data-theme') || 'dark';
  applyTheme(current === 'dark' ? 'light' : 'dark');
  loadQuotes();
  loadEnv();
  renderWeather();
}}

(function initTheme() {{
  const params = new URLSearchParams(window.location.search);
  const saved = params.get('theme') || localStorage.getItem('kiosk_theme') || 'dark';
  applyTheme(saved === 'light' ? 'light' : 'dark');
}})();

function updateClock() {{
  const s = new Date().toLocaleTimeString('en-GB', {{ timeZone: 'Asia/Kolkata', hour12: false }});
  document.getElementById('clock').textContent = s + ' IST';
}}

function sparkSvg(points, prevClose, color, id) {{
  if (!points || points.length < 2) return '';
  const w = 320, h = 68, pad = 6;
  const all = prevClose > 0 ? points.concat([prevClose]) : points;
  let min = Math.min(...all), max = Math.max(...all);
  if (max - min < 1e-6) {{ max += 1; min -= 1; }}
  const sx = i => pad + (i / (points.length - 1)) * (w - pad * 2);
  const sy = v => h - pad - ((v - min) / (max - min)) * (h - pad * 2);
  const line = points.map((v, i) => `${{i === 0 ? 'M' : 'L'}}${{sx(i).toFixed(1)}},${{sy(v).toFixed(1)}}`).join(' ');
  const area = `${{line}} L${{sx(points.length - 1).toFixed(1)}},${{h}} L${{sx(0).toFixed(1)}},${{h}} Z`;
  const lastX = sx(points.length - 1).toFixed(1);
  const lastY = sy(points[points.length - 1]).toFixed(1);
  const baseLine = prevClose > 0
    ? `<line x1="${{pad}}" y1="${{sy(prevClose).toFixed(1)}}" x2="${{w - pad}}" y2="${{sy(prevClose).toFixed(1)}}" stroke="${{color}}" stroke-opacity="0.32" stroke-dasharray="3 3" stroke-width="1"/>`
    : '';
  return `<svg viewBox="0 0 ${{w}} ${{h}}" width="100%" height="100%" preserveAspectRatio="none">
    <defs>
      <linearGradient id="g-${{id}}" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="${{color}}" stop-opacity="0.18"/>
        <stop offset="100%" stop-color="${{color}}" stop-opacity="0.0"/>
      </linearGradient>
    </defs>
    ${{baseLine}}
    <path d="${{area}}" fill="url(#g-${{id}})"/>
    <path d="${{line}}" fill="none" stroke="${{color}}" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>
    <circle cx="${{lastX}}" cy="${{lastY}}" r="3" fill="${{color}}"/>
  </svg>`;
}}

function trendGaugeSvg(idx, activeColor) {{
  const angles = [-68, -22, 22, 68];
  const angle = angles[idx] ?? 68;
  return `<svg viewBox="0 0 120 72" width="136" height="80" style="flex-shrink:0;">
    <path d="M 16 62 A 44 44 0 0 1 104 62" fill="none" stroke="rgba(148,163,184,0.22)" stroke-width="10" stroke-linecap="round"/>
    <path d="M 16 62 A 44 44 0 0 1 32 28" fill="none" stroke="${{idx===0?activeColor:'transparent'}}" stroke-width="10" stroke-linecap="round"/>
    <path d="M 36 24 A 44 44 0 0 1 58 18" fill="none" stroke="${{idx===1?activeColor:'transparent'}}" stroke-width="10" stroke-linecap="round"/>
    <path d="M 62 18 A 44 44 0 0 1 84 24" fill="none" stroke="${{idx===2?activeColor:'transparent'}}" stroke-width="10" stroke-linecap="round"/>
    <path d="M 88 28 A 44 44 0 0 1 104 62" fill="none" stroke="${{idx===3?activeColor:'transparent'}}" stroke-width="10" stroke-linecap="round"/>
    <g transform="translate(60,62) rotate(${{angle}})">
      <line x1="0" y1="0" x2="0" y2="-35" stroke="${{activeColor}}" stroke-width="3.6" stroke-linecap="round"/>
      <circle cx="0" cy="0" r="5.5" fill="${{activeColor}}"/>
    </g>
  </svg>`;
}}

function distPipsHtml(count) {{
  const cs = getComputedStyle(document.documentElement);
  const cPos = cs.getPropertyValue('--pos').trim();
  const cAmb = cs.getPropertyValue('--amber').trim();
  const cNeg = cs.getPropertyValue('--neg').trim();
  const total = 5;
  const filled = Math.min(total, Math.max(0, count || 0));
  let html = '';
  for (let i = 0; i < total; i++) {{
    let style = '';
    if (i < filled) {{
      const col = filled <= 1 ? cPos : (filled <= 3 ? cAmb : cNeg);
      style = `background:${{col}};border-color:${{col}};`;
    }}
    html += `<span class="dist-pip" style="${{style}}"></span>`;
  }}
  return html;
}}

function weatherSvg(icon, isDay) {{
  if (icon === 'sun') {{
    if (!isDay) {{
      return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
        <circle class="w-halo" cx="32" cy="32" r="24" fill="#38BDF8"/>
        <path d="M40 13a19 19 0 1 0 10 36 16 16 0 1 1-10-36z" fill="#F59E0B"/>
      </svg>`;
    }}
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <circle class="w-halo" cx="32" cy="32" r="24" fill="#F59E0B"/>
      <circle cx="32" cy="32" r="15" fill="#F59E0B"/>
    </svg>`;
  }}
  if (icon === 'rain') {{
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <circle cx="44" cy="19" r="10" fill="${{isDay ? '#F59E0B' : '#38BDF8'}}" opacity="0.35"/>
      <path d="M24 38h24a8 8 0 0 0 1-16 11 11 0 0 0-21-2A8 8 0 0 0 24 38z" fill="#94A3B8" opacity="0.5"/>
      <path class="w-cloud" d="M16 40h28a9 9 0 0 0 1-18 13 13 0 0 0-25-3A10 10 0 0 0 16 40z" fill="#E8EAED"/>
      <g stroke="#38BDF8" stroke-width="3.2" stroke-linecap="round">
        <line class="w-drop" x1="22" y1="46" x2="19" y2="54"/>
        <line class="w-drop-2" x1="32" y1="46" x2="29" y2="54"/>
        <line class="w-drop" x1="42" y1="46" x2="39" y2="54"/>
      </g>
    </svg>`;
  }}
  if (icon === 'storm') {{
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <path d="M24 36h24a8 8 0 0 0 1-16 11 11 0 0 0-21-2A8 8 0 0 0 24 36z" fill="#64748B" opacity="0.6"/>
      <path class="w-cloud" d="M16 38h28a9 9 0 0 0 1-18 13 13 0 0 0-25-3A10 10 0 0 0 16 38z" fill="#CBD5E1"/>
      <polygon points="34,38 24,50 31,50 28,60 40,45 33,45" fill="#F59E0B"/>
    </svg>`;
  }}
  if (icon === 'cloud') {{
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <path d="M24 36h26a8 8 0 0 0 1-16 11 11 0 0 0-21-2A8 8 0 0 0 24 36z" fill="#94A3B8" opacity="0.55"/>
      <path class="w-cloud" d="M14 46h30a9 9 0 0 0 1-18 13 13 0 0 0-26-3A10 10 0 0 0 14 46z" fill="#E2E8F0"/>
    </svg>`;
  }}
  return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
    <circle cx="43" cy="21" r="11" fill="${{isDay ? '#F59E0B' : '#38BDF8'}}"/>
    <path class="w-cloud" d="M14 46h30a9 9 0 0 0 1-18 13 13 0 0 0-25-3A10 10 0 0 0 14 46z" fill="#E8EAED"/>
  </svg>`;
}}

function weatherTint(icon, isDay) {{
  if (icon === 'rain' || icon === 'storm') return 'rgba(56, 189, 248, 0.14)';
  if (icon === 'sun') return isDay ? 'rgba(245, 158, 11, 0.14)' : 'rgba(56, 189, 248, 0.16)';
  return 'rgba(148, 163, 184, 0.10)';
}}

async function loadQuotes() {{
  try {{
    const r = await fetch('/api/quotes');
    const d = await r.json();
    const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
    const posCol = getComputedStyle(document.documentElement).getPropertyValue('--pos').trim();
    const negCol = getComputedStyle(document.documentElement).getPropertyValue('--neg').trim();

    const stockCards = d.quotes.slice(0, 5).map((q, idx) => {{
      const isPos = q.pct_change >= 0;
      const color = isPos ? posCol : negCol;
      const sign = isPos ? '+' : '';
      const low = q.day_low || q.price;
      const high = q.day_high || q.price;
      const pct = high > low ? Math.max(0, Math.min(100, ((q.price - low) / (high - low)) * 100)) : 50;
      return `<div class="stock-card">
        <div class="stock-top">
          <div>
            <div class="stock-lbl">${{esc(q.label)}}</div>
            <div class="stock-price">${{q.valid ? q.price.toFixed(2) : '--.--'}}</div>
          </div>
          <div class="stock-chg" style="color:${{color}};">${{q.valid ? `${{sign}}${{q.pct_change.toFixed(2)}}% (${{sign}}${{q.change.toFixed(2)}} pts)` : 'No data'}}</div>
        </div>
        <div class="spark-wrap">${{sparkSvg(q.spark, q.prev_close, color, idx)}}</div>
        <div class="range-row">
          <span>L ${{q.valid ? q.day_low.toFixed(0) : '--'}}</span>
          <div class="range-track">
            <div class="range-fill" style="width:${{pct.toFixed(1)}}%;background:${{color}};"></div>
            <div class="range-dot" style="left:${{pct.toFixed(1)}}%;background:${{color}};"></div>
          </div>
          <span>H ${{q.valid ? q.day_high.toFixed(0) : '--'}}</span>
        </div>
      </div>`;
    }}).join('');

    const t = d.trend || {{status: 'Confirmed Uptrend', color: '#22C55E', light_color: '#16A34A', dist_days: 0, note: '', hint: '', idx: 3}};
    const tCol = isDark ? t.color : (t.light_color || t.color);
    const pillLabels = ['Correction', 'Rally', 'Under Pressure', 'UPTREND'];
    const pills = pillLabels.map((lbl, i) => {{
      const active = i === t.idx;
      return `<span class="trend-pill ${{active ? 'active' : ''}}" style="${{active ? `background:${{tCol}};color:${{isDark ? '#0D1F14' : '#FFFFFF'}};` : ''}}">${{lbl}}</span>`;
    }}).join('');

    const trendCard = `<div class="trend-card" style="border-color:${{tCol}};background:linear-gradient(135deg, ${{tCol}}24 0%, var(--card) 72%);">
      <div class="trend-top">
        <div>
          <div class="trend-title">MARKET TREND</div>
          <div class="trend-main" style="color:${{tCol}};">${{esc(t.status)}}</div>
          <div class="dist-label">${{t.dist_days}} DISTRIBUTION DAY${{t.dist_days === 1 ? '' : 'S'}}</div>
          <div class="dist-pips">${{distPipsHtml(t.dist_days)}}</div>
        </div>
        ${{trendGaugeSvg(t.idx, tCol)}}
      </div>
      <div>
        <div class="trend-pills">${{pills}}</div>
        <div class="trend-note">${{esc(t.note || t.hint || '')}}</div>
      </div>
    </div>`;

    document.getElementById('stocks').innerHTML = stockCards + trendCard;
  }} catch (e) {{}}
}}

function clampPct(val, min, max) {{
  return Math.max(0, Math.min(100, ((val - min) / (max - min)) * 100));
}}

function envStyle(val, rules) {{
  for (const r of rules) if (val <= r.max) return r;
  return rules[rules.length - 1];
}}

async function loadEnv() {{
  try {{
    const r = await fetch('/api/env');
    const e = await r.json();
    const statusEl = document.getElementById('env-status');
    const areaEl = document.getElementById('env-area');

    if (!e.valid) {{
      statusEl.innerHTML = `<span class="stale-pill">WAITING FOR MQTT</span>`;
      return;
    }}

    lastIndoorTemp = e.temp;
    renderWeather();

    if (e.stale) {{
      const ageTxt = e.age_sec >= 60 ? `${{Math.floor(e.age_sec / 60)}}m ago` : `${{e.age_sec}}s ago`;
      statusEl.innerHTML = `<span class="stale-pill">STALE · ${{ageTxt}}</span>`;
      areaEl.className = 'env-stale';
    }} else {{
      statusEl.innerHTML = `<span class="live-pill"><span class="live-dot"></span>LIVE</span>`;
      areaEl.className = '';
    }}

    const cs = getComputedStyle(document.documentElement);
    const cBlue = cs.getPropertyValue('--blue').trim();
    const cPos  = cs.getPropertyValue('--pos').trim();
    const cAmb  = cs.getPropertyValue('--amber').trim();
    const cNeg  = cs.getPropertyValue('--neg').trim();

    const t = envStyle(e.temp, [
      {{ max: 20, label: 'COOL', color: cBlue }},
      {{ max: 28, label: 'COMFORT', color: cPos }},
      {{ max: 33, label: 'WARM', color: cAmb }},
      {{ max: 999, label: 'HOT', color: cNeg }},
    ]);
    const h = envStyle(e.humidity, [
      {{ max: 39.9, label: 'DRY', color: cBlue }},
      {{ max: 60, label: 'IDEAL', color: cPos }},
      {{ max: 70, label: 'HUMID', color: cAmb }},
      {{ max: 999, label: 'HIGH', color: cNeg }},
    ]);
    const q = envStyle(e.iaq, [
      {{ max: 50, label: 'GOOD', color: cPos }},
      {{ max: 100, label: 'MOD', color: cBlue }},
      {{ max: 150, label: 'FAIR', color: cAmb }},
      {{ max: 9999, label: 'POOR', color: cNeg }},
    ]);
    const c = envStyle(e.eco2, [
      {{ max: 800, label: 'FRESH', color: cPos }},
      {{ max: 1000, label: 'OK', color: cBlue }},
      {{ max: 1500, label: 'STUFFY', color: cAmb }},
      {{ max: 99999, label: 'VENTILATE', color: cNeg }},
    ]);

    const tDelta = e.temp_delta !== null
      ? `<span style="color:${{e.temp_delta >= 0 ? cNeg : cPos}};">${{e.temp_delta >= 0 ? '▲ +' : '▼ '}}${{e.temp_delta.toFixed(1)}}°</span> ${{esc(e.ref_label)}}`
      : 'Indoor sensor';
    const hDelta = e.hum_delta !== null
      ? `<span style="color:${{e.hum_delta >= 0 ? cAmb : cPos}};">${{e.hum_delta >= 0 ? '▲ +' : '▼ '}}${{e.hum_delta.toFixed(1)}}%</span> ${{esc(e.ref_label)}}`
      : 'Relative humidity';

    areaEl.innerHTML = `
      <div class="env-wide">
        <div class="env-wide-left">
          <span class="env-name">TEMPERATURE</span>
          <div><span class="env-val">${{e.temp.toFixed(1)}}</span><span class="env-unit">°C</span></div>
          <div class="env-foot">${{tDelta}}</div>
        </div>
        <div class="env-wide-right">
          <span class="env-badge" style="color:${{t.color}};border-color:${{t.color}}88;background:${{t.color}}1F;">${{t.label}}</span>
          <div class="gauge-track" style="background:linear-gradient(90deg, #38BDF8, #22C55E, #F59E0B, #F87171);">
            <div class="gauge-marker" style="left:${{clampPct(e.temp, 16, 40)}}%;"></div>
          </div>
        </div>
      </div>

      <div class="env-wide">
        <div class="env-wide-left">
          <span class="env-name">HUMIDITY</span>
          <div><span class="env-val">${{e.humidity.toFixed(1)}}</span><span class="env-unit">%</span></div>
          <div class="env-foot">${{hDelta}}</div>
        </div>
        <div class="env-wide-right">
          <span class="env-badge" style="color:${{h.color}};border-color:${{h.color}}88;background:${{h.color}}1F;">${{h.label}}</span>
          <div class="gauge-track" style="background:linear-gradient(90deg, #38BDF8, #22C55E, #F59E0B, #F87171);">
            <div class="gauge-marker" style="left:${{clampPct(e.humidity, 0, 100)}}%;"></div>
          </div>
        </div>
      </div>

      <div class="env-pair">
        <div class="env-mini">
          <div class="env-wide-top">
            <span class="env-name">IAQ</span>
            <span class="env-badge" style="color:${{q.color}};border-color:${{q.color}}88;background:${{q.color}}1F;">${{q.label}}</span>
          </div>
          <div><span class="env-val">${{e.iaq}}</span><span class="env-unit">idx</span></div>
          <div class="gauge-track"><div class="gauge-fill" style="width:${{Math.max(10, clampPct(e.iaq, 0, 200))}}%;background:${{q.color}};"></div></div>
          <div class="env-foot">TVOC: ${{e.tvoc}} ppb · ${{q.label === 'GOOD' ? 'Fresh air' : q.label}}</div>
        </div>

        <div class="env-mini">
          <div class="env-wide-top">
            <span class="env-name">eCO2</span>
            <span class="env-badge" style="color:${{c.color}};border-color:${{c.color}}88;background:${{c.color}}1F;">${{c.label}}</span>
          </div>
          <div><span class="env-val">${{e.eco2}}</span><span class="env-unit">ppm</span></div>
          <div class="gauge-track"><div class="gauge-fill" style="width:${{Math.max(10, clampPct(e.eco2, 400, 2000))}}%;background:${{c.color}};"></div></div>
          <div class="env-foot">Ventilation: ${{c.label === 'FRESH' ? 'Good' : c.label}}</div>
        </div>
      </div>
    `;
  }} catch (err) {{}}
}}

function renderWeather() {{
  const w = lastWeather;
  const el = document.getElementById('weather-card');
  if (!w || !w.valid) {{
    el.innerHTML = `<div class="weather-hdr"><span>CHENDAMANGALAM WEATHER</span><span>LOADING...</span></div>`;
    return;
  }}

  const tint = weatherTint(w.icon, w.is_day);
  el.style.background = `linear-gradient(135deg, ${{tint}} 0%, var(--card) 70%)`;

  let cmp = 'Live outdoor feed via Open-Meteo';
  if (lastIndoorTemp !== null) {{
    const diff = w.temp - lastIndoorTemp;
    const word = diff <= 0 ? 'cooler' : 'warmer';
    cmp = `Outdoor is ${{diff >= 0 ? '+' : ''}}${{diff.toFixed(1)}}°C ${{word}} than indoor (${{lastIndoorTemp.toFixed(1)}}°C)`;
  }}

  const icoCol = getComputedStyle(document.documentElement).getPropertyValue('--blue').trim() || '#38BDF8';
  const windIco = `<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="${{icoCol}}" stroke-width="2.2" stroke-linecap="round"><path d="M9.59 4.59A2 2 0 1 1 11 8H2m10.59 11.41A2 2 0 1 0 14 16H2m15.73-8.27A2.5 2.5 0 1 1 19.5 12H2"/></svg>`;
  const humIco  = `<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="${{icoCol}}" stroke-width="2.2" stroke-linecap="round"><path d="M12 2.69l5.66 5.66a8 8 0 1 1-11.31 0z"/></svg>`;
  const rainIco = `<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="${{icoCol}}" stroke-width="2.2" stroke-linecap="round"><path d="M4 14.899A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.242M16 14v6M8 14v6M12 16v6"/></svg>`;

  el.innerHTML = `
    <div class="weather-hdr">
      <span>${{esc(w.location)}} WEATHER</span>
      <span>${{esc(w.last_updated)}}</span>
    </div>
    <div class="weather-main">
      ${{weatherSvg(w.icon, w.is_day)}}
      <div>
        <div class="weather-temp">${{w.temp.toFixed(1)}} °C</div>
        <div class="weather-cond">${{esc(w.condition)}}</div>
      </div>
    </div>
    <div class="weather-chips">
      <span class="w-chip">${{windIco}} ${{w.wind_kmh}} km/h · ${{esc(w.wind_dir)}}</span>
      <span class="w-chip">${{humIco}} ${{w.humidity}}% RH</span>
      <span class="w-chip">${{rainIco}} ${{w.precip_mm}} mm</span>
    </div>
    <div class="weather-cmp">
      <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="${{icoCol}}" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polyline points="22 17 13.5 8.5 8.5 13.5 2 7"/><polyline points="16 17 22 17 22 11"/></svg>
      <span>${{esc(cmp)}}</span>
    </div>
  `;
}}

async function loadWeather() {{
  try {{
    const r = await fetch('/api/weather');
    lastWeather = await r.json();
    renderWeather();
  }} catch (err) {{}}
}}

updateClock(); setInterval(updateClock, 1000);
loadQuotes(); loadEnv(); loadWeather();
setInterval(loadQuotes, 15000);
setInterval(loadEnv, 5000);
setInterval(loadWeather, 60000);
</script>
</body>
</html>"""


# ===================== Admin Portal (/admin) =====================
@app.get("/admin", response_class=HTMLResponse)
def admin_view():
    icon_href = _favicon_href()
    icon_type = ' type="image/png"' if icon_href.startswith("/static/") else ' type="image/svg+xml"'
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Mirage Ticker Board Admin — Configuration</title>
<link rel="icon"{icon_type} href="{icon_href}">
<style>
  :root {{
    --blue: #0284C7;
    --pos: #16A34A;
    --neg: #DC2626;
    --bg: #EEF2F7;
    --card: #FFFFFF;
    --text: #0F172A;
    --muted: #475569;
    --border: #CBD5E1;
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    font-family: "Google Sans", "Roboto", system-ui, -apple-system, sans-serif;
    background: var(--bg);
    color: var(--text);
    padding-bottom: 40px;
  }}
  header {{
    background: var(--blue);
    color: #fff;
    padding: 16px 28px;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }}
  header a {{
    color: #fff;
    text-decoration: none;
    font-size: 0.92rem;
    padding: 6px 14px;
    border: 1px solid rgba(255,255,255,0.45);
    border-radius: 9999px;
  }}
  .wrap {{
    max-width: 820px;
    margin: 24px auto;
    padding: 0 20px;
    display: flex;
    flex-direction: column;
    gap: 18px;
  }}
  .panel {{
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 16px;
    padding: 20px 22px;
  }}
  h2 {{
    font-size: 0.95rem;
    color: var(--muted);
    letter-spacing: 0.05em;
    margin-bottom: 14px;
  }}
  .ticker-row {{
    display: grid;
    grid-template-columns: 36px 1.2fr 1fr;
    gap: 10px;
    margin-bottom: 10px;
    align-items: center;
  }}
  .slot-num {{
    font-weight: 700;
    color: var(--muted);
    text-align: center;
  }}
  input, select {{
    width: 100%;
    padding: 10px 12px;
    border: 1px solid var(--border);
    border-radius: 10px;
    font-family: inherit;
    font-size: 0.95rem;
    background: #fff;
  }}
  .trend-grid {{
    display: grid;
    grid-template-columns: 2fr 1fr;
    gap: 12px;
    margin-bottom: 12px;
  }}
  label {{
    display: block;
    font-size: 0.78rem;
    font-weight: 600;
    color: var(--muted);
    margin-bottom: 6px;
  }}
  .actions {{
    display: flex;
    gap: 12px;
    align-items: center;
    margin-top: 4px;
  }}
  button {{
    padding: 10px 20px;
    border: none;
    border-radius: 9999px;
    font-family: inherit;
    font-weight: 600;
    font-size: 0.92rem;
    cursor: pointer;
  }}
  .btn-primary {{ background: var(--blue); color: #fff; }}
  .btn-secondary {{ background: #E2E8F0; color: var(--text); }}
  #msg {{ font-size: 0.9rem; font-weight: 600; }}
  .status-line {{
    display: flex;
    justify-content: space-between;
    font-size: 0.86rem;
    color: var(--muted);
    margin-bottom: 8px;
  }}
  pre {{
    background: #F1F5F9;
    padding: 12px;
    border-radius: 10px;
    font-size: 0.84rem;
    overflow-x: auto;
  }}
  footer {{
    max-width: 820px;
    margin: 20px auto 0;
    padding: 0 20px;
    font-size: 0.78rem;
    color: var(--muted);
    text-align: center;
  }}
  footer a {{ color: inherit; }}
</style>
</head>
<body>
  <header>
    <div style="font-size:1.2rem;font-weight:700;">TICKER BOARD · ADMIN</div>
    <a href="/kiosk">Open Kiosk →</a>
  </header>
  <div class="wrap">
    <div class="panel">
      <h2>TRACKED SYMBOLS (FIXED 5 SLOTS)</h2>
      <div id="ticker-rows"></div>
    </div>

    <div class="panel">
      <h2>MARKET TREND (MARKETSMITH STYLE)</h2>
      <div class="trend-grid">
        <div>
          <label for="trend-status">OUTLOOK STATUS</label>
          <select id="trend-status"></select>
        </div>
        <div>
          <label for="trend-dist">DISTRIBUTION DAYS</label>
          <input id="trend-dist" type="number" min="0" max="20" value="0">
        </div>
      </div>
      <div>
        <label for="trend-note">SHORT NOTE (OPTIONAL, MAX 60 CHARS)</label>
        <input id="trend-note" type="text" maxlength="60" placeholder="e.g. Nifty holding 50-DMA">
      </div>
    </div>

    <div class="actions">
      <button class="btn-primary" onclick="saveConfig()">Save &amp; Refresh</button>
      <button class="btn-secondary" onclick="forceRefresh()">Refresh Quotes Only</button>
      <span id="msg"></span>
    </div>

    <div class="panel">
      <h2>SYSTEM STATUS &amp; NICLA ENV</h2>
      <div class="status-line">
        <span id="st-mkt">Market: --</span>
        <span id="st-ts">Quotes Updated: --</span>
      </div>
      <pre id="env-raw">Loading...</pre>
    </div>
  </div>
  <footer>
    <a href="https://www.flaticon.com/free-icons/data-analysis" title="data analysis icons" target="_blank" rel="noopener noreferrer">Data analysis icons created by Magnific - Flaticon</a>
  </footer>
<script>
let currentTickers = [];

function esc(s) {{
  return String(s ?? '').replace(/[&<>"']/g, c => ({{
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }}[c]));
}}

async function loadConfig() {{
  const r = await fetch('/api/admin/config');
  const d = await r.json();
  currentTickers = d.tickers || [];
  while (currentTickers.length < 5) currentTickers.push({{symbol: '', label: ''}});

  document.getElementById('ticker-rows').innerHTML = currentTickers.slice(0, 5).map((t, i) => `
    <div class="ticker-row">
      <div class="slot-num">#${{i + 1}}</div>
      <input id="sym-${{i}}" type="text" value="${{esc(t.symbol)}}" placeholder="e.g. SEDEMAC.NS">
      <input id="lbl-${{i}}" type="text" value="${{esc(t.label)}}" placeholder="Label">
    </div>
  `).join('');

  const sel = document.getElementById('trend-status');
  sel.innerHTML = d.statuses.map(s => `<option value="${{esc(s)}}" ${{s === d.trend.status ? 'selected' : ''}}>${{esc(s)}}</option>`).join('');
  document.getElementById('trend-dist').value = d.trend.dist_days ?? 0;
  document.getElementById('trend-note').value = d.trend.note || '';

  document.getElementById('st-mkt').textContent = 'Market: ' + (d.market_open ? 'LIVE' : 'CLOSED');
  document.getElementById('st-ts').textContent = 'Quotes Updated: ' + (d.last_updated || '--');
  document.getElementById('env-raw').textContent = JSON.stringify({{env: d.env, weather: d.weather}}, null, 2);
}}

async function saveConfig() {{
  const msg = document.getElementById('msg');
  msg.style.color = '#0284C7';
  msg.textContent = 'Saving...';

  const tickers = [];
  for (let i = 0; i < 5; i++) {{
    const symbol = document.getElementById(`sym-${{i}}`).value.trim();
    const label = document.getElementById(`lbl-${{i}}`).value.trim();
    if (symbol && label) tickers.push({{symbol, label}});
  }}

  const payload = {{
    tickers,
    trend: {{
      status: document.getElementById('trend-status').value,
      dist_days: parseInt(document.getElementById('trend-dist').value || '0', 10),
      note: document.getElementById('trend-note').value.trim(),
    }}
  }};

  const r = await fetch('/api/admin/config', {{
    method: 'POST',
    headers: {{'Content-Type': 'application/json'}},
    body: JSON.stringify(payload),
  }});

  if (r.ok) {{
    msg.style.color = '#16A34A';
    msg.textContent = 'Saved & refreshed!';
    loadConfig();
  }} else {{
    const err = await r.json().catch(() => ({{}}));
    msg.style.color = '#DC2626';
    msg.textContent = err.detail || 'Save failed';
  }}
}}

async function forceRefresh() {{
  const msg = document.getElementById('msg');
  msg.style.color = '#0284C7';
  msg.textContent = 'Refreshing...';
  const r = await fetch('/api/admin/refresh', {{method: 'POST'}});
  if (r.ok) {{
    msg.style.color = '#16A34A';
    msg.textContent = 'Quotes refreshed!';
    loadConfig();
  }}
}}

loadConfig();
</script>
</body>
</html>"""