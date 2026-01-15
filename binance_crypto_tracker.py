#!/usr/bin/env python3
"""
Binance Crypto Tracker - Unified Historical + Real-Time Data Pipeline
======================================================================

A comprehensive cryptocurrency tracking tool that combines:
1. Historical data fetching via REST API (backfill)
2. Real-time streaming via WebSocket (live updates)

Designed for AI-driven trading tools and LLM integration.

Usage:
    # Full pipeline: Historical backfill + Real-time streaming
    python binance_crypto_tracker.py

    # Historical only
    python binance_crypto_tracker.py --historical-only

    # Real-time only
    python binance_crypto_tracker.py --realtime-only

    # Custom configuration
    python binance_crypto_tracker.py --days 7 --interval 4h --top 5

Author: AI Trading Tools Pipeline
License: MIT
"""

import argparse
import asyncio
import csv
import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Optional
from urllib.parse import urlencode

# Check dependencies
try:
    import websockets
    HAS_WEBSOCKETS = True
except ImportError:
    HAS_WEBSOCKETS = False

try:
    import requests
    HAS_REQUESTS = True
except ImportError:
    HAS_REQUESTS = False


# =============================================================================
# Configuration
# =============================================================================

@dataclass
class TrackerConfig:
    """Unified configuration for the crypto tracker."""

    # API Endpoints
    REST_BASE_URL: str = "https://api.binance.com"
    WS_BASE_URL: str = "wss://stream.binance.com:9443"

    # Data Parameters
    quote_asset: str = "USDT"
    min_volume_usd: float = 1_000_000
    top_n: int = 5

    # Historical Settings
    historical_days: int = 30
    historical_interval: str = "1h"
    historical_symbols_count: int = 10

    # Real-time Settings
    realtime_update_interval: int = 60
    realtime_max_runtime: Optional[int] = 300  # None for continuous

    # Trending Score Weights
    weight_price_change: float = 0.30
    weight_volume: float = 0.30
    weight_trade_count: float = 0.20
    weight_volatility: float = 0.20

    # Output
    output_dir: str = "data"
    historical_subdir: str = "historical"
    realtime_subdir: str = "realtime"

    # Rate Limiting
    request_delay: float = 0.1

    # Excluded assets (stablecoins, wrapped tokens)
    excluded_bases: tuple = ('USDC', 'BUSD', 'DAI', 'TUSD', 'USDP', 'FDUSD', 'WBTC', 'WETH')


# =============================================================================
# Data Models
# =============================================================================

@dataclass
class TickerData:
    """Unified ticker data model."""
    symbol: str
    base_asset: str
    quote_asset: str
    current_price: float
    price_change_percent: float
    high_price: float
    low_price: float
    open_price: float
    volume: float
    quote_volume: float
    trade_count: int
    timestamp_utc: str = ""
    volatility_percent: float = 0.0
    trending_score: float = 0.0
    rank: int = 0

    def __post_init__(self):
        if self.open_price > 0:
            self.volatility_percent = ((self.high_price - self.low_price) / self.open_price) * 100


@dataclass
class KlineData:
    """Historical candlestick data."""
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


@dataclass
class DataSnapshot:
    """Container for a point-in-time data snapshot."""
    timestamp_utc: str
    snapshot_type: str  # 'historical' or 'realtime'
    top_trending: list = field(default_factory=list)
    total_analyzed: int = 0
    filter_criteria: str = ""

    def to_llm_context(self) -> str:
        """Generate LLM-ready context string."""
        lines = [
            f"=== Binance Crypto Data ({self.snapshot_type.upper()}) ===",
            f"Timestamp: {self.timestamp_utc}",
            f"Symbols Analyzed: {self.total_analyzed}",
            f"Filter: {self.filter_criteria}",
            "",
            f"Top {len(self.top_trending)} Trending:",
            "-" * 50,
        ]

        for t in self.top_trending:
            direction = "▲" if t.price_change_percent > 0 else "▼"
            lines.append(
                f"#{t.rank} {t.base_asset}: ${t.current_price:,.4f} "
                f"({t.price_change_percent:+.2f}% {direction}) | "
                f"Vol: ${t.quote_volume:,.0f} | Score: {t.trending_score:.1f}"
            )

        return "\n".join(lines)


# =============================================================================
# Trending Score Calculator
# =============================================================================

class TrendingCalculator:
    """Calculates composite trending scores."""

    def __init__(self, config: TrackerConfig):
        self.config = config

    def calculate(self, tickers: list[TickerData]) -> list[TickerData]:
        """Calculate and rank trending scores."""
        if not tickers:
            return []

        # Extract metrics for normalization
        price_changes = [abs(t.price_change_percent) for t in tickers]
        volumes = [t.quote_volume for t in tickers]
        trade_counts = [t.trade_count for t in tickers]
        volatilities = [t.volatility_percent for t in tickers]

        ranges = {
            'price': (min(price_changes), max(price_changes)),
            'volume': (min(volumes), max(volumes)),
            'trades': (min(trade_counts), max(trade_counts)),
            'volatility': (min(volatilities), max(volatilities)),
        }

        for t in tickers:
            t.trending_score = self._score(t, ranges)

        tickers.sort(key=lambda x: x.trending_score, reverse=True)

        for rank, t in enumerate(tickers, 1):
            t.rank = rank

        return tickers

    def _score(self, t: TickerData, ranges: dict) -> float:
        """Compute weighted score."""
        def norm(val, min_v, max_v):
            return ((val - min_v) / (max_v - min_v) * 100) if max_v > min_v else 50

        return round(
            norm(abs(t.price_change_percent), *ranges['price']) * self.config.weight_price_change +
            norm(t.quote_volume, *ranges['volume']) * self.config.weight_volume +
            norm(t.trade_count, *ranges['trades']) * self.config.weight_trade_count +
            norm(t.volatility_percent, *ranges['volatility']) * self.config.weight_volatility,
            2
        )


# =============================================================================
# Historical Data Fetcher (REST API)
# =============================================================================

class HistoricalFetcher:
    """Fetches historical data from Binance REST API."""

    KLINES_ENDPOINT = "/api/v3/klines"
    TICKER_24H_ENDPOINT = "/api/v3/ticker/24hr"

    def __init__(self, config: TrackerConfig):
        self.config = config
        self.logger = logging.getLogger("HistoricalFetcher")
        self._last_request = 0
        self._ensure_dirs()

    def _ensure_dirs(self):
        """Create output directories."""
        path = os.path.join(self.config.output_dir, self.config.historical_subdir)
        os.makedirs(path, exist_ok=True)

    def _rate_limit(self):
        """Enforce rate limiting."""
        elapsed = time.time() - self._last_request
        if elapsed < self.config.request_delay:
            time.sleep(self.config.request_delay - elapsed)
        self._last_request = time.time()

    def _get(self, endpoint: str, params: dict = None) -> dict:
        """Make GET request to Binance API."""
        self._rate_limit()
        url = f"{self.config.REST_BASE_URL}{endpoint}"
        if params:
            url += f"?{urlencode(params)}"

        response = requests.get(url, timeout=30)
        response.raise_for_status()
        return response.json()

    def fetch_tickers(self) -> list[TickerData]:
        """Fetch current 24hr ticker data for all symbols."""
        self.logger.info("Fetching 24hr tickers from REST API...")
        data = self._get(self.TICKER_24H_ENDPOINT)

        tickers = []
        timestamp = datetime.now(timezone.utc).isoformat()

        for item in data:
            symbol = item['symbol']
            if not symbol.endswith(self.config.quote_asset):
                continue

            base = symbol[:-len(self.config.quote_asset)]
            if base in self.config.excluded_bases:
                continue

            quote_vol = float(item['quoteVolume'])
            if quote_vol < self.config.min_volume_usd:
                continue

            tickers.append(TickerData(
                symbol=symbol,
                base_asset=base,
                quote_asset=self.config.quote_asset,
                current_price=float(item['lastPrice']),
                price_change_percent=float(item['priceChangePercent']),
                high_price=float(item['highPrice']),
                low_price=float(item['lowPrice']),
                open_price=float(item['openPrice']),
                volume=float(item['volume']),
                quote_volume=quote_vol,
                trade_count=int(item['count']),
                timestamp_utc=timestamp,
            ))

        self.logger.info(f"Fetched {len(tickers)} tickers")
        return tickers

    def fetch_klines(self, symbol: str, interval: str = None, days: int = None) -> list[KlineData]:
        """Fetch historical klines for a symbol."""
        interval = interval or self.config.historical_interval
        days = days or self.config.historical_days

        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(days=days)

        all_klines = []
        current_start = start_time

        self.logger.info(f"Fetching {days} days of {interval} klines for {symbol}...")

        while current_start < end_time:
            params = {
                'symbol': symbol,
                'interval': interval,
                'startTime': int(current_start.timestamp() * 1000),
                'endTime': int(end_time.timestamp() * 1000),
                'limit': 1000,
            }

            data = self._get(self.KLINES_ENDPOINT, params)
            if not data:
                break

            for item in data:
                all_klines.append(KlineData(
                    symbol=symbol,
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
                ))

            current_start = all_klines[-1].close_time + timedelta(milliseconds=1)

        self.logger.info(f"Fetched {len(all_klines)} klines for {symbol}")
        return all_klines

    def export_tickers(self, tickers: list[TickerData]) -> str:
        """Export tickers to CSV."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        filename = f"historical_tickers_{timestamp}.csv"
        filepath = os.path.join(self.config.output_dir, self.config.historical_subdir, filename)

        columns = [
            'timestamp_utc', 'rank', 'symbol', 'base_asset', 'current_price',
            'price_change_percent', 'quote_volume', 'trade_count',
            'volatility_percent', 'trending_score', 'high_price', 'low_price'
        ]

        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for t in tickers:
                writer.writerow({
                    'timestamp_utc': t.timestamp_utc,
                    'rank': t.rank,
                    'symbol': t.symbol,
                    'base_asset': t.base_asset,
                    'current_price': t.current_price,
                    'price_change_percent': t.price_change_percent,
                    'quote_volume': t.quote_volume,
                    'trade_count': t.trade_count,
                    'volatility_percent': t.volatility_percent,
                    'trending_score': t.trending_score,
                    'high_price': t.high_price,
                    'low_price': t.low_price,
                })

        self.logger.info(f"Exported tickers to: {filepath}")
        return filepath

    def export_klines(self, klines: list[KlineData], symbol: str) -> str:
        """Export klines to CSV."""
        if not klines:
            return None

        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        interval = klines[0].interval
        filename = f"klines_{symbol}_{interval}_{timestamp}.csv"
        filepath = os.path.join(self.config.output_dir, self.config.historical_subdir, filename)

        columns = [
            'symbol', 'interval', 'open_time', 'open_price', 'high_price',
            'low_price', 'close_price', 'volume', 'quote_volume', 'trade_count'
        ]

        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for k in klines:
                writer.writerow({
                    'symbol': k.symbol,
                    'interval': k.interval,
                    'open_time': k.open_time.isoformat(),
                    'open_price': k.open_price,
                    'high_price': k.high_price,
                    'low_price': k.low_price,
                    'close_price': k.close_price,
                    'volume': k.volume,
                    'quote_volume': k.quote_volume,
                    'trade_count': k.trade_count,
                })

        self.logger.info(f"Exported klines to: {filepath}")
        return filepath

    def run(self) -> dict:
        """Run full historical data fetch."""
        self.logger.info("=" * 60)
        self.logger.info("HISTORICAL DATA FETCH")
        self.logger.info("=" * 60)

        results = {'tickers': None, 'klines': {}}
        calculator = TrendingCalculator(self.config)

        # Fetch and rank tickers
        tickers = self.fetch_tickers()
        tickers = calculator.calculate(tickers)
        results['tickers'] = self.export_tickers(tickers[:self.config.top_n])

        # Get top symbols for kline fetch
        top_symbols = [t.symbol for t in tickers[:self.config.historical_symbols_count]]

        # Fetch klines for each
        for idx, symbol in enumerate(top_symbols, 1):
            self.logger.info(f"[{idx}/{len(top_symbols)}] Fetching klines for {symbol}...")
            try:
                klines = self.fetch_klines(symbol)
                results['klines'][symbol] = self.export_klines(klines, symbol)
            except Exception as e:
                self.logger.error(f"Failed to fetch {symbol}: {e}")
                results['klines'][symbol] = None

        return results


# =============================================================================
# Real-Time Streamer (WebSocket)
# =============================================================================

class RealtimeStreamer:
    """Streams real-time data from Binance WebSocket."""

    def __init__(self, config: TrackerConfig):
        self.config = config
        self.logger = logging.getLogger("RealtimeStreamer")
        self.calculator = TrendingCalculator(config)
        self._running = False
        self._ensure_dirs()

    def _ensure_dirs(self):
        """Create output directories."""
        path = os.path.join(self.config.output_dir, self.config.realtime_subdir)
        os.makedirs(path, exist_ok=True)

    @property
    def ws_url(self) -> str:
        return f"{self.config.WS_BASE_URL}/ws/!ticker@arr"

    async def stream(self):
        """Main WebSocket streaming loop."""
        self._running = True
        start_time = asyncio.get_event_loop().time()
        last_save = start_time

        self.logger.info(f"Connecting to: {self.ws_url}")

        try:
            async with websockets.connect(
                self.ws_url,
                ping_interval=20,
                ping_timeout=10,
            ) as ws:
                self.logger.info("Connected to Binance WebSocket")

                while self._running:
                    current = asyncio.get_event_loop().time()

                    # Check runtime limit
                    if (self.config.realtime_max_runtime and
                        current - start_time >= self.config.realtime_max_runtime):
                        self.logger.info("Max runtime reached")
                        break

                    try:
                        msg = await asyncio.wait_for(ws.recv(), timeout=30)
                        snapshot = self._process(msg)

                        if snapshot and current - last_save >= self.config.realtime_update_interval:
                            self._save(snapshot)
                            last_save = current

                    except asyncio.TimeoutError:
                        self.logger.warning("Timeout, reconnecting...")
                        break

        except Exception as e:
            self.logger.error(f"WebSocket error: {e}")

    def _process(self, msg: str) -> Optional[DataSnapshot]:
        """Process WebSocket message."""
        try:
            data = json.loads(msg)
            timestamp = datetime.now(timezone.utc).isoformat()

            tickers = []
            for item in data:
                symbol = item['s']
                if not symbol.endswith(self.config.quote_asset):
                    continue

                base = symbol[:-len(self.config.quote_asset)]
                if base in self.config.excluded_bases:
                    continue

                quote_vol = float(item['q'])
                if quote_vol < self.config.min_volume_usd:
                    continue

                tickers.append(TickerData(
                    symbol=symbol,
                    base_asset=base,
                    quote_asset=self.config.quote_asset,
                    current_price=float(item['c']),
                    price_change_percent=float(item['P']),
                    high_price=float(item['h']),
                    low_price=float(item['l']),
                    open_price=float(item['o']),
                    volume=float(item['v']),
                    quote_volume=quote_vol,
                    trade_count=int(item['n']),
                    timestamp_utc=timestamp,
                ))

            if not tickers:
                return None

            tickers = self.calculator.calculate(tickers)

            return DataSnapshot(
                timestamp_utc=timestamp,
                snapshot_type='realtime',
                top_trending=tickers[:self.config.top_n],
                total_analyzed=len(tickers),
                filter_criteria=f"{self.config.quote_asset} pairs, >${self.config.min_volume_usd:,.0f} volume",
            )

        except Exception as e:
            self.logger.error(f"Processing error: {e}")
            return None

    def _save(self, snapshot: DataSnapshot):
        """Save snapshot to CSV and display."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        filename = f"realtime_trending_{timestamp}.csv"
        filepath = os.path.join(self.config.output_dir, self.config.realtime_subdir, filename)

        columns = [
            'timestamp_utc', 'rank', 'symbol', 'base_asset', 'current_price',
            'price_change_percent', 'quote_volume', 'trade_count',
            'volatility_percent', 'trending_score'
        ]

        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for t in snapshot.top_trending:
                writer.writerow({
                    'timestamp_utc': t.timestamp_utc,
                    'rank': t.rank,
                    'symbol': t.symbol,
                    'base_asset': t.base_asset,
                    'current_price': t.current_price,
                    'price_change_percent': t.price_change_percent,
                    'quote_volume': t.quote_volume,
                    'trade_count': t.trade_count,
                    'volatility_percent': t.volatility_percent,
                    'trending_score': t.trending_score,
                })

        print("\n" + snapshot.to_llm_context())
        print(f"\nSaved: {filepath}")

    def stop(self):
        """Stop streaming."""
        self._running = False

    def run(self):
        """Run the real-time streamer."""
        self.logger.info("=" * 60)
        self.logger.info("REAL-TIME STREAMING")
        self.logger.info("=" * 60)
        asyncio.run(self.stream())


# =============================================================================
# Unified Tracker
# =============================================================================

class BinanceCryptoTracker:
    """
    Unified tracker combining historical fetch + real-time streaming.

    This is the main entry point for the complete data pipeline.
    """

    def __init__(self, config: TrackerConfig = None):
        self.config = config or TrackerConfig()
        self.logger = logging.getLogger("CryptoTracker")

    def run_historical(self) -> dict:
        """Run historical data fetch only."""
        if not HAS_REQUESTS:
            self.logger.error("'requests' library required for historical fetch")
            self.logger.error("Install with: pip install requests")
            return {}

        fetcher = HistoricalFetcher(self.config)
        return fetcher.run()

    def run_realtime(self):
        """Run real-time streaming only."""
        if not HAS_WEBSOCKETS:
            self.logger.error("'websockets' library required for real-time streaming")
            self.logger.error("Install with: pip install websockets")
            return

        streamer = RealtimeStreamer(self.config)

        def handler(sig, frame):
            self.logger.info("Stopping...")
            streamer.stop()

        signal.signal(signal.SIGINT, handler)
        signal.signal(signal.SIGTERM, handler)

        streamer.run()

    def run_full_pipeline(self):
        """Run complete pipeline: historical backfill + real-time streaming."""
        print("""
╔══════════════════════════════════════════════════════════════╗
║     Binance Crypto Tracker - Full Pipeline                   ║
║     Historical Backfill + Real-Time Streaming                ║
╠══════════════════════════════════════════════════════════════╣
║  Phase 1: Historical data fetch (REST API)                   ║
║  Phase 2: Real-time streaming (WebSocket)                    ║
║                                                              ║
║  Press Ctrl+C to stop                                        ║
╚══════════════════════════════════════════════════════════════╝
        """)

        # Phase 1: Historical
        self.logger.info("\n" + "=" * 60)
        self.logger.info("PHASE 1: HISTORICAL BACKFILL")
        self.logger.info("=" * 60 + "\n")

        historical_results = self.run_historical()

        if historical_results:
            print("\n" + "-" * 40)
            print("Historical Data Exported:")
            print(f"  Tickers: {historical_results.get('tickers', 'N/A')}")
            for sym, path in historical_results.get('klines', {}).items():
                status = "✓" if path else "✗"
                print(f"  {status} {sym}")
            print("-" * 40)

        # Phase 2: Real-time
        self.logger.info("\n" + "=" * 60)
        self.logger.info("PHASE 2: REAL-TIME STREAMING")
        self.logger.info("=" * 60 + "\n")

        self.run_realtime()

        print("\nTracker stopped. Thank you!")


# =============================================================================
# CLI
# =============================================================================

def parse_args():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Binance Crypto Tracker - Historical + Real-Time Data Pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python binance_crypto_tracker.py                    # Full pipeline
  python binance_crypto_tracker.py --historical-only # Historical only
  python binance_crypto_tracker.py --realtime-only   # Real-time only
  python binance_crypto_tracker.py --days 7 --top 10 # Custom settings
        """
    )

    parser.add_argument('--historical-only', action='store_true',
                       help='Fetch historical data only (no real-time)')
    parser.add_argument('--realtime-only', action='store_true',
                       help='Stream real-time data only (no historical)')

    parser.add_argument('--days', type=int, default=30,
                       help='Days of historical data to fetch (default: 30)')
    parser.add_argument('--interval', type=str, default='1h',
                       help='Kline interval (1m, 5m, 1h, 4h, 1d) (default: 1h)')
    parser.add_argument('--top', type=int, default=5,
                       help='Number of top trending to track (default: 5)')
    parser.add_argument('--symbols', type=int, default=10,
                       help='Number of symbols for historical klines (default: 10)')

    parser.add_argument('--runtime', type=int, default=300,
                       help='Real-time runtime in seconds (default: 300, 0=unlimited)')

    return parser.parse_args()


def setup_logging():
    """Configure logging."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def main():
    """Main entry point."""
    setup_logging()
    args = parse_args()

    # Build config from args
    config = TrackerConfig(
        historical_days=args.days,
        historical_interval=args.interval,
        historical_symbols_count=args.symbols,
        top_n=args.top,
        realtime_max_runtime=args.runtime if args.runtime > 0 else None,
    )

    tracker = BinanceCryptoTracker(config)

    if args.historical_only:
        tracker.run_historical()
    elif args.realtime_only:
        tracker.run_realtime()
    else:
        tracker.run_full_pipeline()


if __name__ == "__main__":
    main()
