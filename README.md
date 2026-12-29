# Ticker Board

Ticker Board is a FastAPI-based dashboard for displaying a small set of stock or index symbols alongside an optional market-trend status and environmental readings from a Nicla Sense or another MQTT publisher.

The application serves:

- `/kiosk` - full-screen market and environmental display
- `/admin` - configuration portal for symbols and market trend
- `/docs` - interactive FastAPI/OpenAPI documentation

## Features

- Displays up to five Yahoo Finance symbols
- Refreshes quotes every 30 seconds while the NSE/BSE regular market is open (09:15-15:30 IST, Monday-Friday)
- Refreshes quotes every 5 minutes outside regular market hours
- Uses cached quote values when Yahoo Finance returns an error
- Receives temperature, humidity, IAQ, TVOC, and eCO2 MQTT payloads
- Persists configured symbols and market-trend data in JSON files
- Provides a market-trend status, distribution-day count, and short note
- Includes a refresh-only action and automatic refresh after configuration changes

## Requirements

- Python 3.11 or newer for local execution
- Docker and Docker Compose for the containerized setup
- Network access to Yahoo Finance
- Optional MQTT broker access for environmental readings

## Quick Start with Docker Compose

The included Compose file maps the application to port `8050`, mounts `./data` for persistent configuration, and uses the default timezone and MQTT settings:

```bash
docker compose up -d
```

Open:

- Kiosk: http://localhost:8050/kiosk
- Admin: http://localhost:8050/admin
- API docs: http://localhost:8050/docs
- Health check: http://localhost:8050/health

Stop the stack:

```bash
docker compose down
```

### Docker Compose Environment

The current `docker-compose.yml` uses these values:

| Variable | Default | Purpose |
|---|---|---|
| `TZ` | `Asia/Kolkata` | Container timezone |
| `MQTT_BROKER` | `192.168.0.176` | MQTT broker hostname or IP address |
| `MQTT_TOPIC` | `env/nicla` | Topic containing environmental JSON |

To use a different broker or topic, update the `environment` section in `docker-compose.yml`.

## Run Locally

Create and activate a virtual environment, install dependencies, and start Uvicorn:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app:app --host 0.0.0.0 --port 8050 --reload
```

The application writes to `/app/data` by default. For local execution outside Docker, set `DATA_DIR` explicitly:

```bash
DATA_DIR=./data \
MQTT_BROKER=192.168.0.176 \
MQTT_TOPIC=env/nicla \
uvicorn app:app --host 0.0.0.0 --port 8050
```

## Configuration

Use the admin portal at `/admin` to configure:

- One to five tracked symbols
- A display label for each symbol
- Market-trend status
- Distribution-day count
- A short trend note

Symbol examples include `SEDEMAC.NS`, `SHAILY.NS`, `DATAPATTNS.NS`, `^NSEI`, and `^BSESN`. Symbols are normalized to uppercase and labels to uppercase when saved.

The kiosk refreshes quotes every 15 seconds and environmental data every 5 seconds from the API.

## MQTT Environmental Data

The MQTT listener connects to `MQTT_BROKER:MQTT_PORT` and subscribes to `MQTT_TOPIC` at application startup.

The JSON payload can use these primary and alternate field names:

| Display value | Accepted JSON fields |
|---|---|
| Temperature | `temp`, `temperature` |
| Humidity | `humidity`, `hum` |
| IAQ | `iaq`, `indoor_air_quality` |
| TVOC | `tvoc`, `voc` |
| eCO2 | `eco2`, `co2` |

Example payload:

```json
{
  "temp": 24.6,
  "humidity": 52.1,
  "iaq": 42,
  "tvoc": 120,
  "eco2": 611
}
```

Missing values retain their previous cached value. Invalid payload JSON is ignored and logged.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `DATA_DIR` | `/app/data` | Directory for persisted JSON files |
| `TICKERS_FILE` | `<DATA_DIR>/tickers.json` | Ticker configuration file |
| `TREND_FILE` | `<DATA_DIR>/market_trend.json` | Market-trend configuration file |
| `MQTT_BROKER` | `192.168.0.176` | MQTT broker hostname or IP address |
| `MQTT_PORT` | `1883` | MQTT broker port |
| `MQTT_TOPIC` | `env/nicla` | MQTT topic to subscribe to |

## Persisted Data

The application stores configuration in JSON under `DATA_DIR`:

```text
data/
├── tickers.json
└── market_trend.json
```

Example `tickers.json`:

```json
[
  {
    "symbol": "SEDEMAC.NS",
    "label": "SEDEMAC"
  },
  {
    "symbol": "^NSEI",
    "label": "NIFTY 50"
  }
]
```

Example `market_trend.json`:

```json
{
  "status": "Confirmed Uptrend",
  "dist_days": 0,
  "note": "Nifty holding 50-DMA",
  "updated_at": "2026-01-01 09:30 IST"
}
```

If no ticker file exists, the application uses five built-in defaults. If no trend file exists, it uses `Confirmed Uptrend` with zero distribution days.

## API Reference

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Application, market, quote-cache, and MQTT status |
| `GET` | `/api/quotes` | Market state, update time, trend, and quote values |
| `GET` | `/api/env` | Latest MQTT environmental readings |
| `GET` | `/api/trend` | Current market-trend data |
| `GET` | `/api/admin/config` | Tickers, trend, statuses, environment, and market state |
| `POST` | `/api/admin/config` | Save tickers and trend, then refresh quotes |
| `POST` | `/api/admin/refresh` | Refresh quotes immediately |
| `GET` | `/kiosk` | Full-screen kiosk dashboard |
| `GET` | `/admin` | Administration portal |

Example configuration request:

```bash
curl -X POST http://localhost:8050/api/admin/config \
  -H "Content-Type: application/json" \
  -d '{
    "tickers": [
      {"symbol": "SEDEMAC.NS", "label": "SEDEMAC"},
      {"symbol": "^NSEI", "label": "NIFTY 50"}
    ],
    "trend": {
      "status": "Confirmed Uptrend",
      "dist_days": 0,
      "note": "Nifty holding 50-DMA"
    }
  }'
```

The API accepts between 1 and 5 tickers. Trend status must be one of:

- `Confirmed Uptrend`
- `Uptrend Under Pressure`
- `Rally Attempt`
- `Market in Correction`

The trend note is limited to 60 characters and distribution days must be from 0 to 20.

## Build the Docker Image

```bash
docker build -t ticker-board .
docker run --rm -p 8050:8050 \
  -v "$(pwd)/data:/app/data" \
  -e MQTT_BROKER=192.168.0.176 \
  -e MQTT_TOPIC=env/nicla \
  ticker-board
```
