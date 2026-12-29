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
from fastapi.responses import HTMLResponse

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

MQTT_BROKER = os.getenv("MQTT_BROKER", "192.168.0.176")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "env/nicla")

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
            await asyncio.sleep(0.25)  # Gentle stagger to avoid Yahoo rate-limiting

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
        # Matches Nicla Sense Env payload: {"temp":32.2,"hum":69.4,"iaq":1.0,"eco2":400}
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


# ===================== FastAPI Lifespan & Routes =====================
@asynccontextmanager
async def lifespan(app: FastAPI):
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    mqtt_thread = threading.Thread(target=start_mqtt_loop, daemon=True)
    mqtt_thread.start()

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
    --magenta: #E6007B;
    --green: #00A854;
    --bg: #F4F6FA;
    --card: #FFFFFF;
    --text: #141824;
    --muted: #6B7280;
    --border: #E2E6EE;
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
  }
  header {
    background: var(--blue);
    color: #fff;
    padding: 16px 28px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-size: 1.4rem;
    font-weight: 700;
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
    padding: 24px 28px;
    display: grid;
    grid-template-columns: 2fr 1fr;
    gap: 24px;
    overflow: hidden;
  }
  .grid-stocks {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 18px;
    align-content: start;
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
    min-height: 135px;
  }
  .card.neg { border-left-color: var(--magenta); }
  .card.full { grid-column: span 2; }
  .card-top {
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .label { font-size: 1.15rem; font-weight: 700; color: var(--muted); }
  .pill {
    padding: 6px 12px;
    border-radius: 6px;
    color: #fff;
    font-size: 1rem;
    font-weight: 700;
    background: var(--blue);
  }
  .pill.neg { background: var(--magenta); }
  .price { font-size: 2.6rem; font-weight: 700; margin-top: 10px; }
  .chg { font-size: 1.1rem; font-weight: 600; color: var(--blue); margin-top: 4px; }
  .chg.neg { color: var(--magenta); }
  .env-col {
    display: flex;
    flex-direction: column;
    gap: 16px;
  }
  .env-title {
    font-size: 1rem;
    font-weight: 700;
    color: var(--muted);
    letter-spacing: 0.05em;
  }
  .env-card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 18px 22px;
    border-left: 6px solid var(--blue);
    display: flex;
    justify-content: space-between;
    align-items: baseline;
  }
  .env-card.warn { border-left-color: var(--magenta); }
  .env-val { font-size: 2.1rem; font-weight: 700; }
  .env-unit { font-size: 1rem; color: var(--muted); margin-left: 6px; }
  footer {
    background: #EAEEF5;
    border-top: 1px solid var(--border);
    padding: 10px 28px;
    display: flex;
    justify-content: space-between;
    font-size: 0.9rem;
    color: var(--muted);
  }
  @media (max-width: 900px) {
    main { grid-template-columns: 1fr; overflow-y: auto; }
    .grid-stocks { grid-template-columns: 1fr; }
    .card.full { grid-column: span 1; }
  }
</style>
</head>
<body>
  <header>
    <div>TICKER BOARD</div>
    <div class="status"><span id="dot" class="dot"></span><span id="mkt">CLOSED</span></div>
  </header>
  <main>
    <section id="stocks" class="grid-stocks"></section>
    <section class="env-col">
      <div class="env-title">NICLA SENSE ENV</div>
      <div id="env-cards" style="display:flex;flex-direction:column;gap:14px;"></div>
    </section>
  </main>
  <footer>
    <span id="ts-quotes">X8 Quotes: --</span>
    <span id="ts-env">Nicla Env: --</span>
  </footer>
<script>
async function loadQuotes() {
  try {
    const r = await fetch('/api/quotes');
    const d = await r.json();
    document.getElementById('mkt').textContent = d.market_open ? 'LIVE' : 'CLOSED';
    document.getElementById('dot').className = 'dot' + (d.market_open ? ' live' : '');
    document.getElementById('ts-quotes').textContent = 'X8 Quotes: ' + (d.last_updated || '--');
    const el = document.getElementById('stocks');
    el.innerHTML = d.quotes.map((q, i) => {
      const neg = q.pct_change < 0;
      const cls = neg ? 'neg' : '';
      const full = (i === d.quotes.length - 1 && d.quotes.length % 2 === 1) ? ' full' : '';
      const sign = q.change >= 0 ? '+' : '';
      return `<div class="card ${cls}${full}">
        <div class="card-top">
          <span class="label">${q.label}</span>
          <span class="pill ${cls}">${q.valid ? (q.pct_change >= 0 ? '+' : '') + q.pct_change.toFixed(2) + '%' : 'N/A'}</span>
        </div>
        <div class="price">${q.valid ? q.price.toFixed(2) : '--.--'}</div>
        <div class="chg ${cls}">${q.valid ? sign + q.change.toFixed(2) + ' pts' : 'No data'}</div>
      </div>`;
    }).join('');
  } catch (e) {}
}

async function loadEnv() {
  try {
    const r = await fetch('/api/env');
    const e = await r.json();
    document.getElementById('ts-env').textContent = 'Nicla Env: ' + (e.last_updated || '--');
    if (!e.valid) return;
    const warn = e.iaq > 100 ? ' warn' : '';
    document.getElementById('env-cards').innerHTML = `
      <div class="env-card"><span class="label">TEMPERATURE</span><div><span class="env-val">${e.temp.toFixed(1)}</span><span class="env-unit">°C</span></div></div>
      <div class="env-card"><span class="label">HUMIDITY</span><div><span class="env-val">${e.humidity.toFixed(1)}</span><span class="env-unit">%</span></div></div>
      <div class="env-card${warn}"><span class="label">IAQ</span><div><span class="env-val">${e.iaq}</span><span class="env-unit">idx</span></div></div>
      <div class="env-card${warn}"><span class="label">eCO2</span><div><span class="env-val">${e.eco2}</span><span class="env-unit">ppm</span></div></div>
    `;
  } catch (err) {}
}

loadQuotes(); loadEnv();
setInterval(loadQuotes, 15000);
setInterval(loadEnv, 5000);
</script>
</body>
</html>"""