import asyncio
import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, time as dtime
from pathlib import Path
from typing import Dict, List
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
import paho.mqtt.client as mqtt
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

# ===================== Configuration =====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

IST = ZoneInfo("Asia/Kolkata")
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
TICKERS_FILE = Path(os.getenv("TICKERS_FILE", str(DATA_DIR / "tickers.json")))
TREND_FILE = Path(os.getenv("TREND_FILE", str(DATA_DIR / "market_trend.json")))

MQTT_BROKER = os.getenv("MQTT_BROKER", "192.168.0.176")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "env/nicla")
ENV_STALE_SEC = int(os.getenv("ENV_STALE_SEC", "60"))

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
    "Confirmed Uptrend": {"color": "#00A854", "bg": "#ECFDF3", "hint": "Best time to buy breakouts"},
    "Uptrend Under Pressure": {"color": "#D97706", "bg": "#FFFBEB", "hint": "Distribution days rising; caution"},
    "Rally Attempt": {"color": "#1951FF", "bg": "#EEF2FF", "hint": "Wait for follow-through day"},
    "Market in Correction": {"color": "#E6007B", "bg": "#FDF2F8", "hint": "Avoid fresh buys; preserve capital"},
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
    61: ("Light Rain", "rain"),
    63: ("Rain", "rain"),
    65: ("Heavy Rain", "rain"),
    80: ("Rain Showers", "rain"),
    81: ("Mod. Showers", "rain"),
    82: ("Heavy Showers", "rain"),
    95: ("Thunderstorm", "storm"),
    96: ("Storm + Hail", "storm"),
    99: ("Severe Storm", "storm"),
}

# ===================== Global State =====================
quotes_cache: Dict[str, dict] = {}
last_updated: str = ""

env_cache: dict = {
    "temp": 0.0,
    "humidity": 0.0,
    "iaq": 0,
    "tvoc": 0,
    "eco2": 0,
    "last_updated": "",
    "valid": False,
}
last_env_ts: float = 0.0

weather_cache: dict = {
    "location": WEATHER_LABEL,
    "temp": 0.0,
    "humidity": 0,
    "wind_kmh": 0.0,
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
    return {**base, "color": meta["color"], "bg": meta["bg"], "hint": meta["hint"]}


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


# ===================== Yahoo Finance Polling =====================
async def fetch_one(client: httpx.AsyncClient, symbol: str, label: str) -> dict:
    encoded = quote(symbol, safe="")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{encoded}?interval=1d&range=1d"
    headers = {"User-Agent": "Mozilla/5.0 (TickerBoard/1.0)"}

    for attempt in range(2):
        try:
            resp = await client.get(url, headers=headers, timeout=10.0)
            resp.raise_for_status()
            meta = resp.json()["chart"]["result"][0]["meta"]

            price = float(meta.get("regularMarketPrice", 0.0))
            prev_close = float(
                meta.get("chartPreviousClose") or meta.get("previousClose") or 0.0
            )
            change = price - prev_close if prev_close else 0.0
            pct = (change / prev_close) * 100.0 if prev_close else 0.0

            if price > 0:
                return {
                    "symbol": symbol,
                    "label": label,
                    "price": round(price, 2),
                    "change": round(change, 2),
                    "pct_change": round(pct, 2),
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
        "change": 0.0,
        "pct_change": 0.0,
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
        f"&current=temperature_2m,relative_humidity_2m,is_day,weather_code,wind_speed_10m"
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
        env_cache["temp"] = round(
            float(payload.get("temp", payload.get("temperature", env_cache["temp"]))), 1
        )
        env_cache["humidity"] = round(
            float(payload.get("humidity", payload.get("hum", env_cache["humidity"]))), 1
        )
        env_cache["iaq"] = int(
            float(payload.get("iaq", payload.get("indoor_air_quality", env_cache["iaq"])))
        )
        env_cache["tvoc"] = int(
            float(payload.get("tvoc", payload.get("voc", env_cache["tvoc"])))
        )
        env_cache["eco2"] = int(
            float(payload.get("eco2", payload.get("co2", env_cache["eco2"])))
        )
        env_cache["last_updated"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        env_cache["valid"] = True
        last_env_ts = time.time()
    except Exception as exc:
        logging.warning(f"MQTT parse error on {msg.topic}: {exc}")


def start_mqtt_loop() -> None:
    client = mqtt.Client()
    client.on_connect = _on_mqtt_connect
    client.on_message = _on_mqtt_message
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        client.loop_forever()
    except Exception as exc:
        logging.error(f"MQTT connection error ({MQTT_BROKER}:{MQTT_PORT}): {exc}")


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


app = FastAPI(title="Ticker Board API", lifespan=lifespan)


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
                    "change": 0.0,
                    "pct_change": 0.0,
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
    return JSONResponse({**env_cache, "age_sec": age_sec, "stale": stale})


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
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Ticker Board Kiosk</title>
<style>
  :root {
    --blue: #1951FF;
    --header-bg: #1951FF;
    --magenta: #E6007B;
    --green: #00A854;
    --amber: #D97706;
    --bg: #F4F6FA;
    --card: #FFFFFF;
    --footer-bg: #EAEEF5;
    --text: #141824;
    --muted: #6B7280;
    --border: #E2E6EE;
    --btn-border: rgba(255, 255, 255, 0.35);
    --btn-bg: rgba(255, 255, 255, 0.14);
  }
  [data-theme="dark"] {
    --blue: #3B82F6;
    --header-bg: #0F172A;
    --magenta: #F43F5E;
    --green: #22C55E;
    --amber: #F59E0B;
    --bg: #0B1120;
    --card: #111827;
    --footer-bg: #0F172A;
    --text: #F1F5F9;
    --muted: #94A3B8;
    --border: #1E293B;
    --btn-border: rgba(255, 255, 255, 0.2);
    --btn-bg: rgba(255, 255, 255, 0.08);
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: "Intel One Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
    background: var(--bg);
    color: var(--text);
    height: 100vh;
    display: flex;
    flex-direction: column;
    overflow: hidden;
    cursor: none;
  }
  header {
    background: var(--header-bg);
    color: #fff;
    padding: 16px 28px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-size: 1.4rem;
    font-weight: 700;
    border-bottom: 1px solid rgba(255, 255, 255, 0.08);
  }
  .header-right {
    display: flex;
    align-items: center;
    gap: 20px;
  }
  .theme-btn {
    background: var(--btn-bg);
    color: #fff;
    border: 1px solid var(--btn-border);
    border-radius: 8px;
    padding: 6px 12px;
    font-family: inherit;
    font-size: 0.85rem;
    font-weight: 700;
    cursor: pointer;
  }
  .status {
    display: flex;
    align-items: center;
    gap: 10px;
    font-size: 1.05rem;
    font-weight: 500;
  }
  .dot {
    width: 12px;
    height: 12px;
    border-radius: 50%;
    background: #CBD5E1;
  }
  .dot.live { background: #22C55E; }
  main {
    flex: 1;
    padding: 20px 28px;
    display: grid;
    grid-template-columns: 2fr 1fr;
    gap: 24px;
    overflow: hidden;
    align-items: stretch;
  }
  .col-wrap {
    display: flex;
    flex-direction: column;
    gap: 12px;
    min-height: 0;
  }
  .section-title {
    font-size: 0.95rem;
    font-weight: 700;
    color: var(--muted);
    letter-spacing: 0.05em;
    display: flex;
    justify-content: space-between;
    align-items: center;
    height: 28px;
  }
  .grid-stocks {
    flex: 1;
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    grid-template-rows: repeat(3, 1fr);
    gap: 16px;
    min-height: 0;
  }
  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 20px 22px;
    border-left: 6px solid var(--blue);
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 0;
  }
  .card.neg { border-left-color: var(--magenta); }
  .card-top {
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .label { font-size: 1.05rem; font-weight: 700; color: var(--muted); }
  .pill {
    padding: 6px 12px;
    border-radius: 6px;
    color: #fff;
    font-size: 0.98rem;
    font-weight: 700;
    background: var(--blue);
  }
  .pill.neg { background: var(--magenta); }
  .price { font-size: 2.5rem; font-weight: 700; margin-top: 8px; }
  .chg { font-size: 1.05rem; font-weight: 600; color: var(--blue); margin-top: 4px; }
  .chg.neg { color: var(--magenta); }
  .trend-card {
    border-left: 6px solid var(--green);
    justify-content: space-between;
  }
  .trend-status {
    font-size: 1.65rem;
    font-weight: 700;
    line-height: 1.2;
    margin-top: 8px;
  }
  .trend-meta {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-top: 8px;
    font-size: 0.92rem;
    color: var(--muted);
  }
  .dist-pill {
    padding: 4px 10px;
    border-radius: 6px;
    font-size: 0.85rem;
    font-weight: 700;
    color: #fff;
  }
  .env-stack {
    flex: 1;
    display: flex;
    flex-direction: column;
    gap: 12px;
    min-height: 0;
  }
  #env-cards {
    display: flex;
    flex-direction: column;
    gap: 12px;
    flex: 4;
    min-height: 0;
  }
  .env-card, .weather-card {
    flex: 1;
    min-height: 0;
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 12px 18px;
    border-left: 6px solid var(--blue);
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
  }
  .env-card.warn { border-left-color: var(--magenta); }
  .env-val { font-size: 1.9rem; font-weight: 700; }
  .env-unit { font-size: 0.95rem; color: var(--muted); margin-left: 4px; }
  .env-badge {
    font-size: 0.7rem;
    font-weight: 700;
    padding: 2px 7px;
    border-radius: 5px;
    color: #fff;
    margin-left: 6px;
    vertical-align: middle;
  }
  .env-left { display: flex; flex-direction: column; gap: 3px; }
  .env-sub { font-size: 0.76rem; color: var(--muted); }
  .env-stale-banner {
    background: #FFFBEB;
    color: #B45309;
    border: 1px solid #FCD34D;
    border-radius: 8px;
    padding: 4px 9px;
    font-size: 0.78rem;
    font-weight: 700;
  }
  .env-cards-stale {
    opacity: 0.55;
    filter: grayscale(0.3);
  }
  .weather-left {
    display: flex;
    align-items: center;
    gap: 12px;
  }
  .weather-icon {
    width: 44px;
    height: 44px;
    flex-shrink: 0;
  }
  .weather-loc {
    font-size: 0.78rem;
    font-weight: 700;
    color: var(--muted);
    letter-spacing: 0.04em;
  }
  .weather-cond {
    font-size: 1rem;
    font-weight: 700;
    color: var(--text);
  }
  .weather-right {
    text-align: right;
  }
  footer {
    background: var(--footer-bg);
    border-top: 1px solid var(--border);
    padding: 10px 28px;
    display: flex;
    justify-content: space-between;
    font-size: 0.9rem;
    color: var(--muted);
  }
  @media (max-width: 900px) {
    main { grid-template-columns: 1fr; overflow-y: auto; }
    .grid-stocks { grid-template-columns: 1fr; grid-template-rows: auto; }
  }
</style>
</head>
<body>
  <header>
    <div>TICKER BOARD</div>
    <div class="header-right">
      <button id="theme-toggle" class="theme-btn" onclick="toggleTheme()">LIGHT</button>
      <div class="status"><span id="dot" class="dot"></span><span id="mkt">CLOSED</span></div>
    </div>
  </header>
  <main>
    <section class="col-wrap">
      <div class="section-title">
        <span>MARKETS</span>
      </div>
      <div id="stocks" class="grid-stocks"></div>
    </section>

    <section class="col-wrap">
      <div class="section-title">
        <span>NICLA SENSE ENV</span>
        <span id="env-status"></span>
      </div>
      <div class="env-stack">
        <div id="env-cards"></div>
        <div id="weather-card" class="weather-card"></div>
      </div>
    </section>
  </main>
  <footer>
    <span id="ts-quotes">X8 Quotes: --</span>
    <span id="ts-env">Nicla Env: --</span>
  </footer>
<script>
function applyTheme(theme) {
  document.documentElement.setAttribute('data-theme', theme);
  localStorage.setItem('kiosk_theme', theme);
  const btn = document.getElementById('theme-toggle');
  if (btn) btn.textContent = theme === 'dark' ? 'LIGHT' : 'DARK';
}

function toggleTheme() {
  const current = document.documentElement.getAttribute('data-theme') || 'dark';
  applyTheme(current === 'dark' ? 'light' : 'dark');
  loadQuotes();
  loadEnv();
  loadWeather();
}

(function initTheme() {
  const params = new URLSearchParams(window.location.search);
  const saved = params.get('theme') || localStorage.getItem('kiosk_theme') || 'dark';
  applyTheme(saved === 'light' ? 'light' : 'dark');
})();

function weatherSvg(icon, isDay) {
  if (icon === 'sun') {
    if (!isDay) {
      return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
        <path d="M40 16a18 18 0 1 0 10 32 16 16 0 1 1-10-32z" fill="#93C5FD" stroke="#3B82F6" stroke-width="2.5"/>
      </svg>`;
    }
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <circle cx="32" cy="32" r="13" fill="#FBBF24"/>
      <g stroke="#F59E0B" stroke-width="3" stroke-linecap="round">
        <line x1="32" y1="8" x2="32" y2="14"/><line x1="32" y1="50" x2="32" y2="56"/>
        <line x1="8" y1="32" x2="14" y2="32"/><line x1="50" y1="32" x2="56" y2="32"/>
        <line x1="15" y1="15" x2="19" y2="19"/><line x1="45" y1="45" x2="49" y2="49"/>
        <line x1="49" y1="15" x2="45" y2="19"/><line x1="19" y1="45" x2="15" y2="49"/>
      </g>
    </svg>`;
  }
  if (icon === 'rain') {
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <path d="M18 38h28a10 10 0 0 0 1-20 14 14 0 0 0-27-3A11 11 0 0 0 18 38z" fill="#94A3B8"/>
      <g stroke="#3B82F6" stroke-width="3" stroke-linecap="round">
        <line x1="22" y1="44" x2="19" y2="52"/><line x1="32" y1="44" x2="29" y2="52"/><line x1="42" y1="44" x2="39" y2="52"/>
      </g>
    </svg>`;
  }
  if (icon === 'storm') {
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <path d="M18 36h28a10 10 0 0 0 1-20 14 14 0 0 0-27-3A11 11 0 0 0 18 36z" fill="#64748B"/>
      <polygon points="34,37 24,50 31,50 28,60 40,45 33,45" fill="#FBBF24"/>
    </svg>`;
  }
  if (icon === 'cloud') {
    return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
      <path d="M18 44h28a10 10 0 0 0 1-20 14 14 0 0 0-27-3A11 11 0 0 0 18 44z" fill="#94A3B8"/>
    </svg>`;
  }
  return `<svg class="weather-icon" viewBox="0 0 64 64" fill="none">
    <circle cx="24" cy="24" r="10" fill="${isDay ? '#FBBF24' : '#93C5FD'}"/>
    <path d="M22 44h24a9 9 0 0 0 1-18 12 12 0 0 0-23-2A9 9 0 0 0 22 44z" fill="#94A3B8"/>
  </svg>`;
}

async function loadQuotes() {
  try {
    const r = await fetch('/api/quotes');
    const d = await r.json();
    document.getElementById('mkt').textContent = d.market_open ? 'LIVE' : 'CLOSED';
    document.getElementById('dot').className = 'dot' + (d.market_open ? ' live' : '');
    document.getElementById('ts-quotes').textContent = 'X8 Quotes: ' + (d.last_updated || '--');

    const stockCards = d.quotes.slice(0, 5).map((q) => {
      const neg = q.pct_change < 0;
      const cls = neg ? 'neg' : '';
      const sign = q.change >= 0 ? '+' : '';
      return `<div class="card ${cls}">
        <div class="card-top">
          <span class="label">${q.label}</span>
          <span class="pill ${cls}">${q.valid ? (q.pct_change >= 0 ? '+' : '') + q.pct_change.toFixed(2) + '%' : 'N/A'}</span>
        </div>
        <div class="price">${q.valid ? q.price.toFixed(2) : '--.--'}</div>
        <div class="chg ${cls}">${q.valid ? sign + q.change.toFixed(2) + ' pts' : 'No data'}</div>
      </div>`;
    }).join('');

    const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
    const t = d.trend || {status: 'Confirmed Uptrend', color: '#00A854', bg: '#ECFDF3', dist_days: 0, note: '', hint: ''};
    const tBg = isDark ? 'var(--card)' : t.bg;
    const trendCard = `<div class="card trend-card" style="border-left-color:${t.color};background:${tBg};">
      <div class="card-top">
        <span class="label">MARKET TREND</span>
        <span class="dist-pill" style="background:${t.color};">${t.dist_days} DIST</span>
      </div>
      <div class="trend-status" style="color:${t.color};">${t.status}</div>
      <div class="trend-meta">
        <span>${t.note || t.hint || ''}</span>
      </div>
    </div>`;

    document.getElementById('stocks').innerHTML = stockCards + trendCard;
  } catch (e) {}
}

function envStyle(val, rules) {
  for (const r of rules) {
    if (val <= r.max) return r;
  }
  return rules[rules.length - 1];
}

async function loadEnv() {
  try {
    const r = await fetch('/api/env');
    const e = await r.json();
    document.getElementById('ts-env').textContent = 'Nicla Env: ' + (e.last_updated || '--');

    const statusEl = document.getElementById('env-status');
    const cardsEl = document.getElementById('env-cards');

    if (!e.valid) {
      statusEl.innerHTML = `<span class="env-stale-banner">WAITING FOR MQTT</span>`;
      return;
    }

    if (e.stale) {
      const ageTxt = e.age_sec >= 60 ? `${Math.floor(e.age_sec / 60)}m ago` : `${e.age_sec}s ago`;
      statusEl.innerHTML = `<span class="env-stale-banner">STALE · ${ageTxt}</span>`;
      cardsEl.className = 'env-cards-stale';
    } else {
      statusEl.innerHTML = `<span style="color:#00A854;font-weight:700;font-size:0.8rem;">● LIVE</span>`;
      cardsEl.className = '';
    }

    const t = envStyle(e.temp, [
      { max: 20,   label: 'COOL',    color: '#1951FF', bg: '#EEF2FF' },
      { max: 28,   label: 'COMFORT', color: '#00A854', bg: '#ECFDF3' },
      { max: 33,   label: 'WARM',    color: '#D97706', bg: '#FFFBEB' },
      { max: 999,  label: 'HOT',     color: '#E6007B', bg: '#FDF2F8' },
    ]);

    const h = envStyle(e.humidity, [
      { max: 39.9, label: 'DRY',   color: '#1951FF', bg: '#EEF2FF' },
      { max: 60,   label: 'IDEAL', color: '#00A854', bg: '#ECFDF3' },
      { max: 70,   label: 'HUMID', color: '#D97706', bg: '#FFFBEB' },
      { max: 999,  label: 'HIGH',  color: '#E6007B', bg: '#FDF2F8' },
    ]);

    const q = envStyle(e.iaq, [
      { max: 50,   label: 'GOOD', color: '#00A854', bg: '#ECFDF3' },
      { max: 100,  label: 'MOD',  color: '#1951FF', bg: '#EEF2FF' },
      { max: 150,  label: 'FAIR', color: '#D97706', bg: '#FFFBEB' },
      { max: 9999, label: 'POOR', color: '#E6007B', bg: '#FDF2F8' },
    ]);

    const c = envStyle(e.eco2, [
      { max: 800,   label: 'FRESH',     color: '#00A854', bg: '#ECFDF3' },
      { max: 1000,  label: 'OK',        color: '#1951FF', bg: '#EEF2FF' },
      { max: 1500,  label: 'STUFFY',    color: '#D97706', bg: '#FFFBEB' },
      { max: 99999, label: 'VENTILATE', color: '#E6007B', bg: '#FDF2F8' },
    ]);

    const isDark = document.documentElement.getAttribute('data-theme') === 'dark';
    const card = (name, val, unit, st, sub = '') => `
      <div class="env-card" style="border-left-color:${st.color};background:${isDark ? 'var(--card)' : st.bg};">
        <div class="env-left">
          <div>
            <span class="label">${name}</span>
            <span class="env-badge" style="background:${st.color};">${st.label}</span>
          </div>
          ${sub ? `<span class="env-sub">${sub}</span>` : ''}
        </div>
        <div>
          <span class="env-val" style="color:${st.color};">${val}</span>
          <span class="env-unit">${unit}</span>
        </div>
      </div>`;

    cardsEl.innerHTML =
      card('TEMPERATURE', e.temp.toFixed(1), '°C', t) +
      card('HUMIDITY', e.humidity.toFixed(1), '%', h) +
      card('IAQ', e.iaq, 'idx', q, e.tvoc ? `TVOC: ${e.tvoc} ppb` : '') +
      card('eCO2', e.eco2, 'ppm', c);
  } catch (err) {}
}

async function loadWeather() {
  try {
    const r = await fetch('/api/weather');
    const w = await r.json();
    const el = document.getElementById('weather-card');
    if (!w.valid) {
      el.innerHTML = `<div class="weather-loc">${w.location} WEATHER · LOADING...</div>`;
      return;
    }
    el.innerHTML = `
      <div class="weather-left">
        ${weatherSvg(w.icon, w.is_day)}
        <div>
          <div class="weather-loc">${w.location} · ${w.last_updated}</div>
          <div class="weather-cond">${w.condition}</div>
          <div class="env-sub">RH ${w.humidity}% · Wind ${w.wind_kmh} km/h</div>
        </div>
      </div>
      <div class="weather-right">
        <span class="env-val">${w.temp.toFixed(1)}</span><span class="env-unit">°C</span>
      </div>
    `;
  } catch (err) {}
}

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
    return """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Ticker Board Admin</title>
<style>
  :root {
    --blue: #1951FF;
    --bg: #F4F6FA;
    --card: #FFFFFF;
    --text: #141824;
    --muted: #6B7280;
    --border: #E2E6EE;
    --green: #00A854;
    --magenta: #E6007B;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: "Intel One Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
    background: var(--bg);
    color: var(--text);
    padding-bottom: 40px;
  }
  header {
    background: var(--blue);
    color: #fff;
    padding: 16px 28px;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  header a {
    color: #fff;
    text-decoration: none;
    font-size: 0.95rem;
    padding: 6px 12px;
    border: 1px solid rgba(255,255,255,0.45);
    border-radius: 6px;
  }
  .wrap {
    max-width: 820px;
    margin: 24px auto;
    padding: 0 20px;
    display: flex;
    flex-direction: column;
    gap: 20px;
  }
  .panel {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 20px 22px;
  }
  h2 {
    font-size: 1rem;
    color: var(--muted);
    letter-spacing: 0.05em;
    margin-bottom: 14px;
  }
  .ticker-row {
    display: grid;
    grid-template-columns: 36px 1.2fr 1fr;
    gap: 10px;
    margin-bottom: 10px;
    align-items: center;
  }
  .slot-num {
    font-weight: 700;
    color: var(--muted);
    text-align: center;
  }
  input, select {
    width: 100%;
    padding: 10px 12px;
    border: 1px solid var(--border);
    border-radius: 8px;
    font-family: inherit;
    font-size: 0.95rem;
    background: #fff;
  }
  .trend-grid {
    display: grid;
    grid-template-columns: 2fr 1fr;
    gap: 12px;
    margin-bottom: 12px;
  }
  label {
    display: block;
    font-size: 0.8rem;
    color: var(--muted);
    margin-bottom: 6px;
  }
  .actions {
    display: flex;
    gap: 12px;
    align-items: center;
    margin-top: 8px;
  }
  button {
    padding: 10px 18px;
    border: none;
    border-radius: 8px;
    font-family: inherit;
    font-weight: 700;
    font-size: 0.95rem;
    cursor: pointer;
  }
  .btn-primary { background: var(--blue); color: #fff; }
  .btn-secondary { background: #E5E7EB; color: var(--text); }
  #msg { font-size: 0.9rem; font-weight: 700; }
  .status-line {
    display: flex;
    justify-content: space-between;
    font-size: 0.88rem;
    color: var(--muted);
    margin-bottom: 8px;
  }
  pre {
    background: #F1F5F9;
    padding: 12px;
    border-radius: 8px;
    font-size: 0.85rem;
    overflow-x: auto;
  }
</style>
</head>
<body>
  <header>
    <div style="font-size:1.25rem;font-weight:700;">TICKER BOARD · ADMIN</div>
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
      <button class="btn-primary" onclick="saveConfig()">Save & Refresh</button>
      <button class="btn-secondary" onclick="forceRefresh()">Refresh Quotes Only</button>
      <span id="msg"></span>
    </div>

    <div class="panel">
      <h2>SYSTEM STATUS & NICLA ENV</h2>
      <div class="status-line">
        <span id="st-mkt">Market: --</span>
        <span id="st-ts">Quotes Updated: --</span>
      </div>
      <pre id="env-raw">Loading...</pre>
    </div>
  </div>
<script>
let currentTickers = [];

async function loadConfig() {
  const r = await fetch('/api/admin/config');
  const d = await r.json();
  currentTickers = d.tickers || [];
  while (currentTickers.length < 5) currentTickers.push({symbol: '', label: ''});

  document.getElementById('ticker-rows').innerHTML = currentTickers.slice(0, 5).map((t, i) => `
    <div class="ticker-row">
      <div class="slot-num">#${i + 1}</div>
      <input id="sym-${i}" type="text" value="${t.symbol}" placeholder="e.g. SEDEMAC.NS">
      <input id="lbl-${i}" type="text" value="${t.label}" placeholder="Label">
    </div>
  `).join('');

  const sel = document.getElementById('trend-status');
  sel.innerHTML = d.statuses.map(s => `<option value="${s}" ${s === d.trend.status ? 'selected' : ''}>${s}</option>`).join('');
  document.getElementById('trend-dist').value = d.trend.dist_days ?? 0;
  document.getElementById('trend-note').value = d.trend.note || '';

  document.getElementById('st-mkt').textContent = 'Market: ' + (d.market_open ? 'LIVE' : 'CLOSED');
  document.getElementById('st-ts').textContent = 'Quotes Updated: ' + (d.last_updated || '--');
  document.getElementById('env-raw').textContent = JSON.stringify({env: d.env, weather: d.weather}, null, 2);
}

async function saveConfig() {
  const msg = document.getElementById('msg');
  msg.style.color = '#1951FF';
  msg.textContent = 'Saving...';

  const tickers = [];
  for (let i = 0; i < 5; i++) {
    const symbol = document.getElementById(`sym-${i}`).value.trim();
    const label = document.getElementById(`lbl-${i}`).value.trim();
    if (symbol && label) tickers.push({symbol, label});
  }

  const payload = {
    tickers,
    trend: {
      status: document.getElementById('trend-status').value,
      dist_days: parseInt(document.getElementById('trend-dist').value || '0', 10),
      note: document.getElementById('trend-note').value.trim(),
    }
  };

  const r = await fetch('/api/admin/config', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify(payload),
  });

  if (r.ok) {
    msg.style.color = '#00A854';
    msg.textContent = 'Saved & refreshed!';
    loadConfig();
  } else {
    const err = await r.json().catch(() => ({}));
    msg.style.color = '#E6007B';
    msg.textContent = err.detail || 'Save failed';
  }
}

async function forceRefresh() {
  const msg = document.getElementById('msg');
  msg.style.color = '#1951FF';
  msg.textContent = 'Refreshing...';
  const r = await fetch('/api/admin/refresh', {method: 'POST'});
  if (r.ok) {
    msg.style.color = '#00A854';
    msg.textContent = 'Quotes refreshed!';
    loadConfig();
  }
}

loadConfig();
</script>
</body>
</html>"""