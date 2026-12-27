import asyncio
import json
import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import datetime, time as dtime
from pathlib import Path
from typing import Dict, List
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
import paho.mqtt.client as mqtt
from fastapi import FastAPI
from fastapi.responses import JSONResponse

# ===================== Configuration =====================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

IST = ZoneInfo("Asia/Kolkata")
DATA_DIR = Path(os.getenv("DATA_DIR", "/app/data"))
TICKERS_FILE = Path(os.getenv("TICKERS_FILE", str(DATA_DIR / "tickers.json")))

MQTT_BROKER = os.getenv("MQTT_BROKER", "192.168.0.176")  # Set in docker-compose.yml
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "env/nicla")
# MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
# MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")

DEFAULT_TICKERS: List[Dict[str, str]] = [
    {"symbol": "SEDEMAC.NS", "label": "SEDEMAC"},
    {"symbol": "SHAILY.NS", "label": "SHAILY"},
    {"symbol": "DATAPATTNS.NS", "label": "DATAPATTNS"},
    {"symbol": "^NSEI", "label": "NIFTY 50"},
    {"symbol": "^BSESN", "label": "SENSEX"},
]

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


# ===================== Helpers =====================
def is_market_open() -> bool:
    """NSE/BSE regular session: Mon–Fri, 09:15–15:30 IST."""
    now = datetime.now(IST)
    if now.weekday() >= 5:  # Saturday=5, Sunday=6
        return False
    current_t = now.time()
    return dtime(9, 15) <= current_t <= dtime(15, 30)


def load_tickers() -> List[Dict[str, str]]:
    if TICKERS_FILE.exists():
        try:
            data = json.loads(TICKERS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list) and data:
                return data
        except Exception as exc:
            logging.warning(f"Failed to read {TICKERS_FILE}, using defaults: {exc}")
    return DEFAULT_TICKERS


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

    # Stale-cache fallback: keep previous valid quote if available
    if symbol in quotes_cache and quotes_cache[symbol].get("valid"):
        return quotes_cache[symbol]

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
            await asyncio.sleep(0.25)  # Stagger to avoid Yahoo rate-limiting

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


# ===================== MQTT Listener (Nicla Sense Env) =====================
def _on_mqtt_connect(client, userdata, flags, rc):
    if rc == 0:
        logging.info(f"MQTT connected to {MQTT_BROKER}:{MQTT_PORT}, subscribing to {MQTT_TOPIC}")
        client.subscribe(MQTT_TOPIC)
    else:
        logging.error(f"MQTT connect failed with rc={rc}")


def _on_mqtt_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        env_cache["temp"] = round(
            float(payload.get("temp", payload.get("temperature", env_cache["temp"]))), 1
        )
        env_cache["humidity"] = round(
            float(payload.get("humidity", env_cache["humidity"])), 1
        )
        env_cache["iaq"] = int(
            payload.get("iaq", payload.get("indoor_air_quality", env_cache["iaq"]))
        )
        env_cache["tvoc"] = int(payload.get("tvoc", env_cache["tvoc"]))
        env_cache["eco2"] = int(payload.get("eco2", payload.get("co2", env_cache["eco2"])))
        env_cache["last_updated"] = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
        env_cache["valid"] = True
    except Exception as exc:
        logging.warning(f"MQTT parse error on {msg.topic}: {exc}")


def start_mqtt_loop() -> None:
    client = mqtt.Client()
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.on_connect = _on_mqtt_connect
    client.on_message = _on_mqtt_message
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        client.loop_forever()
    except Exception as exc:
        logging.error(f"MQTT connection error ({MQTT_BROKER}:{MQTT_PORT}): {exc}")


# ===================== FastAPI Lifespan & Routes =====================
@asynccontextmanager
async def lifespan(app: FastAPI):
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # Start background MQTT listener
    mqtt_thread = threading.Thread(target=start_mqtt_loop, daemon=True)
    mqtt_thread.start()

    # Start background stock quote poller
    poll_task = asyncio.create_task(quote_scheduler())
    try:
        yield
    finally:
        poll_task.cancel()


app = FastAPI(title="Ticker Board API", lifespan=lifespan)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "market_open": is_market_open(),
        "quotes_cached": len(quotes_cache),
        "env_valid": env_cache["valid"],
    }


@app.get("/api/quotes")
async def get_quotes():
    tickers = load_tickers()
    ordered_quotes = []
    for t in tickers:
        sym = t["symbol"]
        if sym in quotes_cache:
            ordered_quotes.append(quotes_cache[sym])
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
            "quotes": ordered_quotes,
        }
    )


@app.get("/api/env")
async def get_env():
    return JSONResponse(env_cache)