# Binance Crypto Tracker

A comprehensive cryptocurrency tracking tool combining **historical data backfill** and **real-time streaming** from Binance. Designed for AI-driven trading tools and LLM integration.

## Features

- **Historical Data Fetch** - REST API backfill for days, months, or years of data
- **Real-Time Streaming** - WebSocket live updates for trending cryptos
- **Unified Pipeline** - Seamless historical → real-time transition
- **LLM-Ready Output** - Formatted for AI context injection
- **Trending Score Algorithm** - Multi-factor ranking system
- **CSV Export** - Structured data for analysis

## Quick Start

```bash
# Install dependencies
pip install websockets requests

# Run full pipeline (30 days history + 5 min real-time)
python binance_crypto_tracker.py

# Historical data only (30 days default)
python binance_crypto_tracker.py --historical-only

# Real-time streaming only
python binance_crypto_tracker.py --realtime-only
```

## Historical Data Examples

The historical fetcher can retrieve data going back to **2017** (when Binance launched). Use the `--days` and `--interval` parameters to customize:

### Short-Term Analysis (Days)

```bash
# Last 7 days, hourly candles, top 10 symbols
python binance_crypto_tracker.py --historical-only --days 7 --interval 1h --symbols 10

# Last 14 days, 15-minute candles (high frequency)
python binance_crypto_tracker.py --historical-only --days 14 --interval 15m --symbols 5
```

### Medium-Term Analysis (Weeks/Months)

```bash
# Last 30 days (default), hourly candles
python binance_crypto_tracker.py --historical-only

# Last 90 days, 4-hour candles
python binance_crypto_tracker.py --historical-only --days 90 --interval 4h --symbols 15

# Last 6 months, 4-hour candles, top 20 symbols
python binance_crypto_tracker.py --historical-only --days 180 --interval 4h --symbols 20
```

### Long-Term Analysis (Months/Years)

```bash
# Last 1 year, daily candles
python binance_crypto_tracker.py --historical-only --days 365 --interval 1d --symbols 20

# Last 2 years, daily candles
python binance_crypto_tracker.py --historical-only --days 730 --interval 1d --symbols 10

# Full history since 2017 (~3000 days), daily candles
python binance_crypto_tracker.py --historical-only --days 3000 --interval 1d --symbols 5
```

### LLM Training Data

```bash
# Comprehensive dataset: 1 year, daily, top 50 symbols
python binance_crypto_tracker.py --historical-only --days 365 --interval 1d --symbols 50

# High-frequency dataset: 30 days, 5-minute candles, top 10
python binance_crypto_tracker.py --historical-only --days 30 --interval 5m --symbols 10
```

## CLI Options

```
python binance_crypto_tracker.py [OPTIONS]

Data Source Options:
  --historical-only    Fetch historical data only (no real-time)
  --realtime-only      Stream real-time data only (no historical)

Historical Data Options:
  --days N             Days of historical data to fetch
                       Default: 30 | Range: 1 to 3000+ (back to 2017)

  --interval INTERVAL  Candlestick/kline interval
                       Default: 1h
                       Options: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 8h, 12h, 1d, 3d, 1w, 1M

  --symbols N          Number of top symbols to fetch historical klines for
                       Default: 10 | Symbols selected by 24hr volume

Trending Options:
  --top N              Number of top trending to display/save
                       Default: 5

Real-Time Options:
  --runtime N          Streaming duration in seconds
                       Default: 300 (5 minutes) | Use 0 for unlimited
```

## Interval Reference

| Interval | Code | Candles per Day | Use Case |
|----------|------|-----------------|----------|
| 1 minute | `1m` | 1,440 | High-frequency trading |
| 5 minutes | `5m` | 288 | Scalping strategies |
| 15 minutes | `15m` | 96 | Intraday trading |
| 1 hour | `1h` | 24 | Swing trading |
| 4 hours | `4h` | 6 | Position trading |
| 1 day | `1d` | 1 | Long-term analysis |
| 1 week | `1w` | 0.14 | Macro trends |

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    DATA PIPELINE                                │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌──────────────────┐    ┌──────────────────┐                   │
│  │  PHASE 1         │    │  PHASE 2         │                   │
│  │  Historical      │───▶│  Real-Time       │                   │
│  │  (REST API)      │    │  (WebSocket)     │                   │
│  └──────────────────┘    └──────────────────┘                   │
│         │                         │                             │
│         ▼                         ▼                             │
│  ┌──────────────────┐    ┌──────────────────┐                   │
│  │ • 24hr Tickers   │    │ • Live Tickers   │                   │
│  │ • Historical     │    │ • Trending Rank  │                   │
│  │   Klines (OHLCV) │    │ • Score Updates  │                   │
│  │   (days/months/  │    │                  │                   │
│  │    years back)   │    │                  │                   │
│  └──────────────────┘    └──────────────────┘                   │
│         │                         │                             │
│         └────────────┬────────────┘                             │
│                      ▼                                          │
│              ┌──────────────────┐                               │
│              │   CSV Export     │                               │
│              │   LLM Context    │                               │
│              └──────────────────┘                               │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## Output Structure

```
data/
├── historical/
│   ├── historical_tickers_YYYYMMDD_HHMMSS.csv    # Current 24hr snapshot
│   ├── klines_BTCUSDT_1h_YYYYMMDD_HHMMSS.csv     # BTC hourly candles
│   ├── klines_ETHUSDT_1h_YYYYMMDD_HHMMSS.csv     # ETH hourly candles
│   └── ...                                        # More symbols
└── realtime/
    ├── realtime_trending_YYYYMMDD_HHMMSS.csv     # Live snapshots
    └── ...
```

## Data Formats

### Ticker CSV

| Column | Description |
|--------|-------------|
| `timestamp_utc` | ISO 8601 timestamp |
| `rank` | Trending rank (1 = highest) |
| `symbol` | Trading pair (e.g., BTCUSDT) |
| `base_asset` | Base currency (e.g., BTC) |
| `current_price` | Last traded price |
| `price_change_percent` | 24-hour price change % |
| `quote_volume` | 24-hour volume in USD |
| `trade_count` | Number of trades |
| `volatility_percent` | Price volatility % |
| `trending_score` | Composite score (0-100) |

### Klines (Candlestick) CSV

| Column | Description |
|--------|-------------|
| `symbol` | Trading pair |
| `interval` | Candle interval (1m, 1h, 1d, etc.) |
| `open_time` | Candle open timestamp |
| `open_price` | Opening price |
| `high_price` | Highest price in period |
| `low_price` | Lowest price in period |
| `close_price` | Closing price |
| `volume` | Base asset volume |
| `quote_volume` | Quote asset volume (USD) |
| `trade_count` | Number of trades in period |

## Trending Score Algorithm

The trending score (0-100) uses weighted normalization:

| Factor | Weight | Source |
|--------|--------|--------|
| Price Change % | 30% | Momentum signal |
| Quote Volume | 30% | Market interest |
| Trade Count | 20% | Activity level |
| Volatility | 20% | Opportunity range |

## LLM Integration

### Loading Data

```python
from llm_trading_integration import TradingContextBuilder, PromptTemplates

builder = TradingContextBuilder()
context = builder.load_latest_snapshot()

# Generate analysis prompt
prompt = PromptTemplates.market_analysis(context)
```

### Available Prompts

```python
PromptTemplates.market_analysis(context)      # Sentiment & insights
PromptTemplates.trading_signal(context)       # Buy/Sell signals
PromptTemplates.portfolio_allocation(context) # Allocation strategy
PromptTemplates.comparative_analysis(context) # Asset comparison
```

### API Integration Examples

**OpenAI:**
```python
from openai import OpenAI
client = OpenAI(api_key="...")
response = client.chat.completions.create(
    model="gpt-4-turbo-preview",
    messages=[{"role": "user", "content": prompt}]
)
```

**Anthropic Claude:**
```python
import anthropic
client = anthropic.Anthropic(api_key="...")
response = client.messages.create(
    model="claude-sonnet-4-20250514",
    messages=[{"role": "user", "content": prompt}]
)
```

## File Structure

```
binance_crypto_tracker/
├── binance_crypto_tracker.py      # Unified pipeline (main entry point)
├── binance_trending_tracker.py    # Real-time only (standalone)
├── binance_historical_fetcher.py  # Historical only (standalone)
├── llm_trading_integration.py     # LLM utilities & prompts
├── requirements.txt               # Dependencies
├── README.md                      # This documentation
└── data/
    ├── historical/                # Historical CSV exports
    └── realtime/                  # Real-time CSV snapshots
```

## 📊 Data Sources (Binance APIs)

This system fetches data from the official Binance public APIs:

### 🌐 API Endpoints

| Category | Endpoint | Method | Description |
|----------|----------|--------|-------------|
| **Base URL (REST)** | `https://api.binance.com` | - | Primary REST API |
| **Base URL (WebSocket)** | `wss://stream.binance.com:9443` | - | Primary WebSocket |

### 1. 💰 **Ticker Data** (REST API)

#### 24hr Ticker Statistics
- **Endpoint**: `GET /api/v3/ticker/24hr`
- **Description**: 24-hour rolling window price change statistics
- **Data Fields**:
  - `symbol` - Trading pair (e.g., BTCUSDT)
  - `priceChange` - Price change in 24hr
  - `priceChangePercent` - Price change percentage
  - `weightedAvgPrice` - Weighted average price
  - `prevClosePrice` - Previous close price
  - `lastPrice` - Latest price
  - `bidPrice` / `askPrice` - Best bid/ask
  - `openPrice` / `highPrice` / `lowPrice` / `closePrice` - OHLC
  - `volume` / `quoteVolume` - Trading volume
  - `openTime` / `closeTime` - Time window
  - `count` - Number of trades

```python
# Example: Fetch all tickers
GET https://api.binance.com/api/v3/ticker/24hr

# Example: Fetch single ticker
GET https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT
```

### 2. 📈 **Klines/Candlestick Data** (REST API)

#### Historical OHLCV Data
- **Endpoint**: `GET /api/v3/klines`
- **Description**: Kline/candlestick bars for a symbol
- **Data Range**: 2017 → Present (since Binance launch)
- **Max per Request**: 1000 candles
- **Data Fields**:
  - `openTime` - Candle open timestamp
  - `open` / `high` / `low` / `close` - OHLC prices
  - `volume` - Base asset volume
  - `closeTime` - Candle close timestamp
  - `quoteVolume` - Quote asset volume
  - `trades` - Number of trades
  - `takerBuyBaseVolume` - Taker buy base volume
  - `takerBuyQuoteVolume` - Taker buy quote volume

```python
# Example: Fetch hourly candles
GET https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1h&limit=1000

# Example: Fetch with time range
GET https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1d&startTime=1609459200000&endTime=1640995200000
```

#### Supported Intervals
| Interval | Code | Description |
|----------|------|-------------|
| 1 minute | `1m` | Ultra short-term |
| 3 minutes | `3m` | Short-term |
| 5 minutes | `5m` | Scalping |
| 15 minutes | `15m` | Intraday |
| 30 minutes | `30m` | Intraday |
| 1 hour | `1h` | Swing trading |
| 2 hours | `2h` | Swing trading |
| 4 hours | `4h` | Position trading |
| 6 hours | `6h` | Position trading |
| 8 hours | `8h` | Position trading |
| 12 hours | `12h` | Daily analysis |
| 1 day | `1d` | Long-term |
| 3 days | `3d` | Long-term |
| 1 week | `1w` | Macro trends |
| 1 month | `1M` | Macro trends |

### 3. 🔴 **Real-Time Streams** (WebSocket)

#### All Market Tickers Stream
- **Stream**: `!ticker@arr`
- **URL**: `wss://stream.binance.com:9443/ws/!ticker@arr`
- **Description**: 24hr rolling window ticker statistics for all symbols
- **Update Frequency**: ~1 second
- **Data Fields**: Same as REST ticker endpoint

```python
# WebSocket connection
wss://stream.binance.com:9443/ws/!ticker@arr

# Combined streams
wss://stream.binance.com:9443/stream?streams=btcusdt@ticker/ethusdt@ticker
```

#### Individual Symbol Streams
| Stream | Format | Description |
|--------|--------|-------------|
| Aggregate Trade | `<symbol>@aggTrade` | Real-time trades |
| Trade | `<symbol>@trade` | Individual trades |
| Kline | `<symbol>@kline_<interval>` | Candlestick updates |
| Mini Ticker | `<symbol>@miniTicker` | Compact 24hr stats |
| Ticker | `<symbol>@ticker` | Full 24hr stats |
| Book Ticker | `<symbol>@bookTicker` | Best bid/ask |
| Depth | `<symbol>@depth<levels>` | Order book |

### 4. 📋 **Exchange Information** (REST API)

#### Exchange Info
- **Endpoint**: `GET /api/v3/exchangeInfo`
- **Description**: Current exchange trading rules and symbol information
- **Data Fields**:
  - `symbols` - All trading pairs
  - `filters` - Trading filters (price, quantity, etc.)
  - `permissions` - Trading permissions
  - `status` - Symbol trading status

```python
# Example: Fetch exchange info
GET https://api.binance.com/api/v3/exchangeInfo

# Example: Fetch specific symbols
GET https://api.binance.com/api/v3/exchangeInfo?symbols=["BTCUSDT","ETHUSDT"]
```

### 🔧 API Usage in This Project

| Feature | API Used | Purpose |
|---------|----------|---------|
| Historical Backfill | `/api/v3/klines` | Fetch OHLCV history |
| Current Snapshot | `/api/v3/ticker/24hr` | Get 24hr statistics |
| Live Streaming | `!ticker@arr` WebSocket | Real-time updates |
| Symbol Discovery | `/api/v3/ticker/24hr` | Find top volume pairs |

### 📚 Official Documentation

- **REST API**: https://developers.binance.com/docs/binance-spot-api-docs/rest-api
- **WebSocket Streams**: https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams
- **General Info**: https://developers.binance.com/docs/binance-spot-api-docs/general-info

## Filtering Criteria

- **Quote Asset**: USDT pairs only
- **Minimum Volume**: $1M 24-hour volume
- **Excluded**: Stablecoins (USDC, BUSD, DAI, etc.)
- **Excluded**: Wrapped tokens (WBTC, WETH)

## Rate Limits & Performance

| Resource | Limit | Handling |
|----------|-------|----------|
| REST API | 1200 req/min | Auto-delay between requests |
| WebSocket | 5 msg/sec | Built-in throttling |
| Connections | 300/IP/5min | Reconnection logic |

**Estimated fetch times:**
- 30 days, 10 symbols, 1h interval: ~30 seconds
- 365 days, 20 symbols, 1d interval: ~2 minutes
- 365 days, 20 symbols, 1h interval: ~10 minutes

## Requirements

- Python 3.10+
- `websockets` - Real-time streaming
- `requests` - Historical data fetch

```bash
pip install websockets requests
```

## License

MIT
