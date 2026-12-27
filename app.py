import asyncio
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, List
from urllib.parse import quote

import httpx
import pytz
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

DATA_FILE = Path("data/tickers.json")
STATIC_DIR = Path("static")
IST = pytz.timezone("Asia/Kolkata")

DEFAULT_TICKERS = [
    {"symbol": "SEDEMAC.NS", "label": "SEDEMAC"},
    {"symbol": "SHAILY.NS", "label": "SHAILY"},
    {"symbol": "DATAPATTNS.NS", "label": "DATAPATTNS"},
    {"symbol": "^NSEI", "label": "NIFTY 50"},
    {"symbol": "^BSESN", "label": "SENSEX"},
]

app = FastAPI(title="Ticker Board API")

# In-memory cache
quotes_cache: Dict[str, dict] = {}
last_updated: str = ""


class TickerItem(BaseModel):
    symbol: str
    label: str


def load_tickers() -> List[dict]:
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    if not DATA_FILE.exists():
        DATA_FILE.write_text(json.dumps(DEFAULT_TICKERS, indent=2))
        return list(DEFAULT_TICKERS)
    try:
        return json.loads(DATA_FILE.read_text())
    except Exception as e:
        logging.error(f"Failed to read tickers.json: {e}")
        return list(DEFAULT_TICKERS)


def save_tickers(tickers: List[dict]) -> None:
    DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
    DATA_FILE.write_text(json.dumps(tickers, indent=2))


def is_market_open() -> bool:
    now = datetime.now(IST)
    if now.weekday() >= 5:  # Sat/Sun
        return False
    mins = now.hour * 60 + now.minute
    return (9 * 60 + 15) <= mins <= (15 * 60 + 30)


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
            prev_close = float(meta.get("chartPreviousClose") or meta.get("previousClose") or 0.0)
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
        except Exception as e:
            logging.warning(f"Fetch failed for {symbol} (attempt {attempt + 1}): {e}")
            await asyncio.sleep(0.5)

    # Fallback: keep previous valid quote if we already have one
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


async def refresh_all_quotes():
    global last_updated
    tickers = load_tickers()
    async with httpx.AsyncClient() as client:
        for t in tickers:
            result = await fetch_one(client, t["symbol"], t["label"])
            quotes_cache[result["symbol"]] = result
            await asyncio.sleep(0.25)  # Gentle stagger to avoid Yahoo rate-limiting
    last_updated = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S IST")
    logging.info(f"Updated {len(tickers)} tickers at {last_updated}")

async def poller_loop():
    while True:
        await refresh_all_quotes()
        sleep_seconds = 30 if is_market_open() else 3600
        await asyncio.sleep(sleep_seconds)


@app.on_event("startup")
async def startup_event():
    load_tickers()
    asyncio.create_task(poller_loop())


@app.get("/api/quotes")
async def get_quotes():
    tickers = load_tickers()
    ordered = [quotes_cache.get(t["symbol"], {"symbol": t["symbol"], "label": t["label"], "price": 0.0, "change": 0.0, "pct_change": 0.0, "valid": False}) for t in tickers]
    return {
        "market_open": is_market_open(),
        "last_updated": last_updated,
        "quotes": ordered,
    }


@app.get("/api/tickers")
async def get_tickers():
    return load_tickers()


@app.post("/api/tickers")
async def add_ticker(item: TickerItem):
    tickers = load_tickers()
    sym = item.symbol.strip().upper()
    if any(t["symbol"] == sym for t in tickers):
        raise HTTPException(status_code=400, detail="Ticker already exists")
    tickers.append({"symbol": sym, "label": item.label.strip()})
    save_tickers(tickers)
    await refresh_all_quotes()
    return tickers


@app.delete("/api/tickers/{symbol:path}")
async def delete_ticker(symbol: str):
    tickers = load_tickers()
    new_list = [t for t in tickers if t["symbol"] != symbol]
    if len(new_list) == len(tickers):
        raise HTTPException(status_code=404, detail="Ticker not found")
    save_tickers(new_list)
    quotes_cache.pop(symbol, None)
    return new_list


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/admin")
async def admin():
    return FileResponse(STATIC_DIR / "admin.html")