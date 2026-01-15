#!/usr/bin/env python3
"""
Binance Historical Data Fetcher
===============================

Fetches historical cryptocurrency data from Binance REST API for backtesting,
analysis, and LLM training purposes.

Data Sources:
- Klines (candlesticks): OHLCV data at various intervals
- 24hr Tickers: Snapshot of all trading pair statistics
- Exchange Info: Available trading pairs and filters

This module complements the real-time WebSocket tracker by providing
historical context for AI-driven trading analysis.

Author: AI Trading Tools Pipeline
License: MIT
"""

import asyncio
import csv
import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import Optional
from urllib.parse import urlencode

try:
    import aiohttp
except ImportError:
    aiohttp = None

# Fallback to synchronous requests if aiohttp not available
try:
    import requests
except ImportError:
    requests = None


# =============================================================================
# Configuration
# =============================================================================

class HistoricalConfig:
    """Configuration for historical data fetching."""

    # Binance REST API
    BASE_URL = "https://api.binance.com"

    # Endpoints
    KLINES_ENDPOINT = "/api/v3/klines"
    TICKER_24H_ENDPOINT = "/api/v3/ticker/24hr"
    EXCHANGE_INFO_ENDPOINT = "/api/v3/exchangeInfo"

    # Rate limiting (Binance allows 1200 requests/min)
    REQUEST_DELAY_SECONDS = 0.1
    MAX_RETRIES = 3

    # Data parameters
    DEFAULT_INTERVAL = "1h"  # 1 hour candles
    DEFAULT_LOOKBACK_DAYS = 30
    MAX_KLINES_PER_REQUEST = 1000  # Binance limit

    # Filtering
    QUOTE_ASSET = "USDT"
    MIN_VOLUME_USD = 1_000_000

    # Output
    OUTPUT_DIR = "data/historical"

    # Valid intervals
    VALID_INTERVALS = [
        "1m", "3m", "5m", "15m", "30m",
        "1h", "2h", "4h", "6h", "8h", "12h",
        "1d", "3d", "1w", "1M"
    ]


# =============================================================================
# Data Models
# =============================================================================

@dataclass
class Kline:
    """Single candlestick/kline data point."""
    symbol: str
    interval: str
    open_time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    close_time: datetime
    quote_volume: float
    trade_count: int
    taker_buy_base_volume: float
    taker_buy_quote_volume: float

    def to_dict(self) -> dict:
        """Convert to dictionary for CSV export."""
        return {
            'symbol': self.symbol,
            'interval': self.interval,
            'open_time': self.open_time.isoformat(),
            'open_price': self.open_price,
            'high_price': self.high_price,
            'low_price': self.low_price,
            'close_price': self.close_price,
            'volume': self.volume,
            'close_time': self.close_time.isoformat(),
            'quote_volume': self.quote_volume,
            'trade_count': self.trade_count,
            'taker_buy_base_volume': self.taker_buy_base_volume,
            'taker_buy_quote_volume': self.taker_buy_quote_volume,
        }


@dataclass
class TickerSnapshot:
    """24-hour ticker snapshot for a symbol."""
    symbol: str
    base_asset: str
    price_change: float
    price_change_percent: float
    weighted_avg_price: float
    prev_close_price: float
    last_price: float
    bid_price: float
    ask_price: float
    open_price: float
    high_price: float
    low_price: float
    volume: float
    quote_volume: float
    open_time: datetime
    close_time: datetime
    trade_count: int

    # Calculated fields
    volatility_percent: float = 0.0
    trending_score: float = 0.0

    def __post_init__(self):
        if self.open_price > 0:
            self.volatility_percent = ((self.high_price - self.low_price) / self.open_price) * 100


# =============================================================================
# HTTP Client
# =============================================================================

class BinanceHTTPClient:
    """
    HTTP client for Binance REST API with rate limiting and retry logic.

    Supports both async (aiohttp) and sync (requests) modes.
    """

    def __init__(self, config: HistoricalConfig = HistoricalConfig):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)
        self._last_request_time = 0

        # Determine available HTTP library
        if aiohttp:
            self.mode = "async"
        elif requests:
            self.mode = "sync"
        else:
            raise ImportError("Neither 'aiohttp' nor 'requests' is installed. "
                            "Install with: pip install aiohttp or pip install requests")

    def _rate_limit(self):
        """Enforce rate limiting between requests."""
        elapsed = time.time() - self._last_request_time
        if elapsed < self.config.REQUEST_DELAY_SECONDS:
            time.sleep(self.config.REQUEST_DELAY_SECONDS - elapsed)
        self._last_request_time = time.time()

    async def _rate_limit_async(self):
        """Async rate limiting."""
        elapsed = time.time() - self._last_request_time
        if elapsed < self.config.REQUEST_DELAY_SECONDS:
            await asyncio.sleep(self.config.REQUEST_DELAY_SECONDS - elapsed)
        self._last_request_time = time.time()

    def get_sync(self, endpoint: str, params: dict = None) -> dict:
        """Synchronous GET request."""
        self._rate_limit()

        url = f"{self.config.BASE_URL}{endpoint}"
        if params:
            url = f"{url}?{urlencode(params)}"

        for attempt in range(self.config.MAX_RETRIES):
            try:
                response = requests.get(url, timeout=30)
                response.raise_for_status()
                return response.json()
            except Exception as e:
                self.logger.warning(f"Request failed (attempt {attempt + 1}): {e}")
                if attempt < self.config.MAX_RETRIES - 1:
                    time.sleep(2 ** attempt)
                else:
                    raise

    async def get_async(self, endpoint: str, params: dict = None) -> dict:
        """Asynchronous GET request."""
        await self._rate_limit_async()

        url = f"{self.config.BASE_URL}{endpoint}"
        if params:
            url = f"{url}?{urlencode(params)}"

        async with aiohttp.ClientSession() as session:
            for attempt in range(self.config.MAX_RETRIES):
                try:
                    async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as response:
                        response.raise_for_status()
                        return await response.json()
                except Exception as e:
                    self.logger.warning(f"Request failed (attempt {attempt + 1}): {e}")
                    if attempt < self.config.MAX_RETRIES - 1:
                        await asyncio.sleep(2 ** attempt)
                    else:
                        raise

    def get(self, endpoint: str, params: dict = None) -> dict:
        """Make GET request (auto-selects sync/async based on context)."""
        if self.mode == "sync":
            return self.get_sync(endpoint, params)
        else:
            # If called from sync context, run async in new loop
            try:
                loop = asyncio.get_running_loop()
                # Already in async context
                return asyncio.ensure_future(self.get_async(endpoint, params))
            except RuntimeError:
                # No running loop, create one
                return asyncio.run(self.get_async(endpoint, params))


# =============================================================================
# Historical Data Fetcher
# =============================================================================

class HistoricalDataFetcher:
    """
    Fetches and processes historical data from Binance REST API.

    Provides methods to:
    - Fetch historical klines (candlesticks) for specific symbols
    - Get current 24hr ticker snapshots for all symbols
    - Calculate historical trending scores
    - Export data to CSV for LLM consumption
    """

    def __init__(self, config: HistoricalConfig = HistoricalConfig):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)
        self.client = BinanceHTTPClient(config)
        self._ensure_output_dir()

    def _ensure_output_dir(self):
        """Create output directory if needed."""
        if not os.path.exists(self.config.OUTPUT_DIR):
            os.makedirs(self.config.OUTPUT_DIR)
            self.logger.info(f"Created directory: {self.config.OUTPUT_DIR}")

    # -------------------------------------------------------------------------
    # Ticker Methods
    # -------------------------------------------------------------------------

    def fetch_all_tickers(self) -> list[TickerSnapshot]:
        """
        Fetch current 24hr ticker data for all symbols.

        Returns:
            List of TickerSnapshot objects for USDT pairs meeting volume threshold.
        """
        self.logger.info("Fetching 24hr ticker data for all symbols...")

        data = self.client.get(self.config.TICKER_24H_ENDPOINT)

        tickers = []
        excluded_bases = {'USDC', 'BUSD', 'DAI', 'TUSD', 'USDP', 'FDUSD', 'WBTC', 'WETH'}

        for item in data:
            symbol = item['symbol']

            # Filter for USDT pairs
            if not symbol.endswith(self.config.QUOTE_ASSET):
                continue

            base_asset = symbol[:-len(self.config.QUOTE_ASSET)]

            # Skip stablecoins and wrapped tokens
            if base_asset in excluded_bases:
                continue

            quote_volume = float(item['quoteVolume'])

            # Skip low volume pairs
            if quote_volume < self.config.MIN_VOLUME_USD:
                continue

            ticker = TickerSnapshot(
                symbol=symbol,
                base_asset=base_asset,
                price_change=float(item['priceChange']),
                price_change_percent=float(item['priceChangePercent']),
                weighted_avg_price=float(item['weightedAvgPrice']),
                prev_close_price=float(item['prevClosePrice']),
                last_price=float(item['lastPrice']),
                bid_price=float(item['bidPrice']),
                ask_price=float(item['askPrice']),
                open_price=float(item['openPrice']),
                high_price=float(item['highPrice']),
                low_price=float(item['lowPrice']),
                volume=float(item['volume']),
                quote_volume=quote_volume,
                open_time=datetime.fromtimestamp(item['openTime'] / 1000, tz=timezone.utc),
                close_time=datetime.fromtimestamp(item['closeTime'] / 1000, tz=timezone.utc),
                trade_count=int(item['count']),
            )
            tickers.append(ticker)

        self.logger.info(f"Fetched {len(tickers)} tickers meeting criteria")
        return tickers

    def get_top_symbols_by_volume(self, limit: int = 20) -> list[str]:
        """
        Get top symbols by 24hr trading volume.

        Args:
            limit: Number of top symbols to return.

        Returns:
            List of symbol strings (e.g., ['BTCUSDT', 'ETHUSDT', ...])
        """
        tickers = self.fetch_all_tickers()
        tickers.sort(key=lambda t: t.quote_volume, reverse=True)
        return [t.symbol for t in tickers[:limit]]

    # -------------------------------------------------------------------------
    # Kline Methods
    # -------------------------------------------------------------------------

    def fetch_klines(
        self,
        symbol: str,
        interval: str = None,
        start_time: datetime = None,
        end_time: datetime = None,
        limit: int = None
    ) -> list[Kline]:
        """
        Fetch historical klines (candlesticks) for a symbol.

        Args:
            symbol: Trading pair (e.g., 'BTCUSDT')
            interval: Candle interval (e.g., '1h', '4h', '1d')
            start_time: Start datetime (default: 30 days ago)
            end_time: End datetime (default: now)
            limit: Max number of klines (default: 1000)

        Returns:
            List of Kline objects.
        """
        interval = interval or self.config.DEFAULT_INTERVAL
        limit = limit or self.config.MAX_KLINES_PER_REQUEST

        if interval not in self.config.VALID_INTERVALS:
            raise ValueError(f"Invalid interval '{interval}'. Valid: {self.config.VALID_INTERVALS}")

        # Default time range
        if end_time is None:
            end_time = datetime.now(timezone.utc)
        if start_time is None:
            start_time = end_time - timedelta(days=self.config.DEFAULT_LOOKBACK_DAYS)

        params = {
            'symbol': symbol.upper(),
            'interval': interval,
            'startTime': int(start_time.timestamp() * 1000),
            'endTime': int(end_time.timestamp() * 1000),
            'limit': min(limit, self.config.MAX_KLINES_PER_REQUEST),
        }

        self.logger.info(f"Fetching {interval} klines for {symbol}...")

        data = self.client.get(self.config.KLINES_ENDPOINT, params)

        klines = []
        for item in data:
            kline = Kline(
                symbol=symbol.upper(),
                interval=interval,
                open_time=datetime.fromtimestamp(item[0] / 1000, tz=timezone.utc),
                open_price=float(item[1]),
                high_price=float(item[2]),
                low_price=float(item[3]),
                close_price=float(item[4]),
                volume=float(item[5]),
                close_time=datetime.fromtimestamp(item[6] / 1000, tz=timezone.utc),
                quote_volume=float(item[7]),
                trade_count=int(item[8]),
                taker_buy_base_volume=float(item[9]),
                taker_buy_quote_volume=float(item[10]),
            )
            klines.append(kline)

        self.logger.info(f"Fetched {len(klines)} klines for {symbol}")
        return klines

    def fetch_klines_extended(
        self,
        symbol: str,
        interval: str = None,
        days: int = None
    ) -> list[Kline]:
        """
        Fetch extended klines data beyond single request limit.

        Makes multiple requests to fetch data for longer time periods.

        Args:
            symbol: Trading pair
            interval: Candle interval
            days: Number of days of history to fetch

        Returns:
            List of all Kline objects for the period.
        """
        interval = interval or self.config.DEFAULT_INTERVAL
        days = days or self.config.DEFAULT_LOOKBACK_DAYS

        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(days=days)

        all_klines = []
        current_start = start_time

        while current_start < end_time:
            klines = self.fetch_klines(
                symbol=symbol,
                interval=interval,
                start_time=current_start,
                end_time=end_time,
                limit=self.config.MAX_KLINES_PER_REQUEST
            )

            if not klines:
                break

            all_klines.extend(klines)

            # Move start time to after last kline
            current_start = klines[-1].close_time + timedelta(milliseconds=1)

            self.logger.info(f"Progress: {len(all_klines)} klines fetched for {symbol}")

        # Remove duplicates and sort
        seen = set()
        unique_klines = []
        for k in all_klines:
            key = (k.symbol, k.open_time)
            if key not in seen:
                seen.add(key)
                unique_klines.append(k)

        unique_klines.sort(key=lambda k: k.open_time)

        self.logger.info(f"Total: {len(unique_klines)} unique klines for {symbol}")
        return unique_klines

    def fetch_multiple_symbols(
        self,
        symbols: list[str] = None,
        interval: str = None,
        days: int = None,
        top_n: int = 10
    ) -> dict[str, list[Kline]]:
        """
        Fetch klines for multiple symbols.

        Args:
            symbols: List of symbols (default: top N by volume)
            interval: Candle interval
            days: Days of history
            top_n: If symbols not provided, fetch top N by volume

        Returns:
            Dict mapping symbol -> list of Klines
        """
        if symbols is None:
            self.logger.info(f"Fetching top {top_n} symbols by volume...")
            symbols = self.get_top_symbols_by_volume(limit=top_n)

        results = {}
        total = len(symbols)

        for idx, symbol in enumerate(symbols, 1):
            self.logger.info(f"[{idx}/{total}] Fetching {symbol}...")
            try:
                klines = self.fetch_klines_extended(
                    symbol=symbol,
                    interval=interval,
                    days=days
                )
                results[symbol] = klines
            except Exception as e:
                self.logger.error(f"Failed to fetch {symbol}: {e}")
                results[symbol] = []

        return results

    # -------------------------------------------------------------------------
    # Export Methods
    # -------------------------------------------------------------------------

    def export_klines_to_csv(
        self,
        klines: list[Kline],
        filename: str = None
    ) -> str:
        """
        Export klines to CSV file.

        Args:
            klines: List of Kline objects
            filename: Output filename (auto-generated if not provided)

        Returns:
            Path to created CSV file.
        """
        if not klines:
            self.logger.warning("No klines to export")
            return None

        symbol = klines[0].symbol
        interval = klines[0].interval

        if filename is None:
            timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            filename = f"klines_{symbol}_{interval}_{timestamp}.csv"

        filepath = os.path.join(self.config.OUTPUT_DIR, filename)

        columns = [
            'symbol', 'interval', 'open_time', 'open_price', 'high_price',
            'low_price', 'close_price', 'volume', 'close_time', 'quote_volume',
            'trade_count', 'taker_buy_base_volume', 'taker_buy_quote_volume'
        ]

        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for kline in klines:
                writer.writerow(kline.to_dict())

        self.logger.info(f"Exported {len(klines)} klines to: {filepath}")
        return filepath

    def export_tickers_to_csv(
        self,
        tickers: list[TickerSnapshot],
        filename: str = None
    ) -> str:
        """
        Export ticker snapshots to CSV.

        Args:
            tickers: List of TickerSnapshot objects
            filename: Output filename

        Returns:
            Path to created CSV file.
        """
        if not tickers:
            return None

        if filename is None:
            timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            filename = f"tickers_snapshot_{timestamp}.csv"

        filepath = os.path.join(self.config.OUTPUT_DIR, filename)

        columns = [
            'symbol', 'base_asset', 'last_price', 'price_change_percent',
            'volume', 'quote_volume', 'trade_count', 'high_price', 'low_price',
            'volatility_percent', 'open_time', 'close_time'
        ]

        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for t in tickers:
                writer.writerow({
                    'symbol': t.symbol,
                    'base_asset': t.base_asset,
                    'last_price': t.last_price,
                    'price_change_percent': t.price_change_percent,
                    'volume': t.volume,
                    'quote_volume': t.quote_volume,
                    'trade_count': t.trade_count,
                    'high_price': t.high_price,
                    'low_price': t.low_price,
                    'volatility_percent': t.volatility_percent,
                    'open_time': t.open_time.isoformat(),
                    'close_time': t.close_time.isoformat(),
                })

        self.logger.info(f"Exported {len(tickers)} tickers to: {filepath}")
        return filepath

    def export_all_data(
        self,
        symbols: list[str] = None,
        interval: str = "1h",
        days: int = 30,
        top_n: int = 10
    ) -> dict:
        """
        Comprehensive export: tickers + historical klines for top symbols.

        Args:
            symbols: Specific symbols to fetch (default: top by volume)
            interval: Kline interval
            days: Days of history
            top_n: Number of top symbols if not specified

        Returns:
            Dict with paths to exported files.
        """
        self.logger.info("=" * 60)
        self.logger.info("Starting comprehensive data export")
        self.logger.info("=" * 60)

        exports = {}

        # Export current tickers
        self.logger.info("\n[1/2] Fetching current ticker snapshot...")
        tickers = self.fetch_all_tickers()
        exports['tickers'] = self.export_tickers_to_csv(tickers)

        # Determine symbols for historical data
        if symbols is None:
            tickers.sort(key=lambda t: t.quote_volume, reverse=True)
            symbols = [t.symbol for t in tickers[:top_n]]

        # Export historical klines
        self.logger.info(f"\n[2/2] Fetching {days} days of {interval} klines for {len(symbols)} symbols...")
        exports['klines'] = {}

        for idx, symbol in enumerate(symbols, 1):
            self.logger.info(f"\n  [{idx}/{len(symbols)}] Processing {symbol}...")
            try:
                klines = self.fetch_klines_extended(symbol, interval, days)
                filepath = self.export_klines_to_csv(klines)
                exports['klines'][symbol] = filepath
            except Exception as e:
                self.logger.error(f"  Failed: {e}")
                exports['klines'][symbol] = None

        self.logger.info("\n" + "=" * 60)
        self.logger.info("Export complete!")
        self.logger.info("=" * 60)

        return exports


# =============================================================================
# CLI Entry Point
# =============================================================================

def setup_logging():
    """Configure logging."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s | %(levelname)-8s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def main():
    """
    CLI entry point for historical data fetching.

    Usage:
        python binance_historical_fetcher.py

    This will fetch:
    - Current 24hr ticker snapshot for all USDT pairs
    - 30 days of hourly klines for top 10 symbols by volume
    """
    setup_logging()

    print("""
╔══════════════════════════════════════════════════════════════╗
║          Binance Historical Data Fetcher                     ║
║          For AI-Driven Trading Tools & LLM Integration       ║
╠══════════════════════════════════════════════════════════════╣
║  Source: Binance REST API                                    ║
║  Data: 24hr Tickers + Historical Klines                      ║
║  Output: CSV files in ./data/historical/                     ║
╚══════════════════════════════════════════════════════════════╝
    """)

    fetcher = HistoricalDataFetcher()

    # Export all data
    exports = fetcher.export_all_data(
        interval="1h",
        days=30,
        top_n=10
    )

    print("\n" + "=" * 60)
    print("EXPORTED FILES:")
    print("=" * 60)
    print(f"\nTickers: {exports['tickers']}")
    print("\nKlines:")
    for symbol, path in exports['klines'].items():
        status = "✓" if path else "✗"
        print(f"  {status} {symbol}: {path or 'FAILED'}")

    print("\nHistorical data export complete!")


if __name__ == "__main__":
    main()
