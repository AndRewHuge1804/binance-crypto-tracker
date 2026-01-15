#!/usr/bin/env python3
"""
Binance Trending Cryptocurrency Tracker
=======================================

A WebSocket-based tool to identify and track the top 5 trending cryptocurrencies
on Binance. Designed for integration with AI-driven trading tools and LLMs.

Data Source: Binance WebSocket Streams
Stream Used: !ticker@arr (24hr ticker for all symbols)

Trending Score Calculation:
    - Price Change %: 30% weight (momentum indicator)
    - Quote Volume: 30% weight (liquidity & market interest)
    - Trade Count: 20% weight (activity level)
    - Price Volatility: 20% weight (high-low range %)

Output: CSV file with LLM-ready structured data

Author: AI Trading Tools Pipeline
License: MIT
"""

import asyncio
import csv
import json
import logging
import os
import signal
import sys
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional

try:
    import websockets
except ImportError:
    print("Error: 'websockets' library not found.")
    print("Install it with: pip install websockets")
    sys.exit(1)


# =============================================================================
# Configuration
# =============================================================================

class Config:
    """Central configuration for the trending tracker."""

    # Binance WebSocket endpoints
    WS_BASE_URL = "wss://stream.binance.com:9443"
    WS_STREAM = "!ticker@arr"

    # Filtering
    QUOTE_ASSET = "USDT"  # Focus on USDT pairs for consistency
    MIN_VOLUME_USD = 1_000_000  # Minimum 24h volume to filter noise

    # Trending score weights (must sum to 1.0)
    WEIGHT_PRICE_CHANGE = 0.30
    WEIGHT_VOLUME = 0.30
    WEIGHT_TRADE_COUNT = 0.20
    WEIGHT_VOLATILITY = 0.20

    # Output
    TOP_N = 5
    OUTPUT_DIR = "data"
    OUTPUT_FILENAME = "trending_crypto_{timestamp}.csv"

    # Runtime
    UPDATE_INTERVAL_SECONDS = 60  # How often to save snapshots
    MAX_RUNTIME_SECONDS = 300  # 5 minutes default, None for continuous


# =============================================================================
# Data Models
# =============================================================================

@dataclass
class TickerData:
    """
    Processed ticker data from Binance WebSocket.

    Structured for LLM consumption with clear field descriptions.
    """
    symbol: str                          # Trading pair (e.g., BTCUSDT)
    base_asset: str                      # Base currency (e.g., BTC)
    quote_asset: str                     # Quote currency (e.g., USDT)

    # Price metrics
    current_price: float                 # Last traded price
    price_change_percent: float          # 24h price change %
    high_price: float                    # 24h high
    low_price: float                     # 24h low
    open_price: float                    # 24h open price

    # Volume metrics
    volume: float                        # 24h volume in base asset
    quote_volume: float                  # 24h volume in quote asset (USD)

    # Activity metrics
    trade_count: int                     # Number of trades in 24h

    # Calculated metrics
    volatility_percent: float = 0.0      # (high - low) / open * 100
    trending_score: float = 0.0          # Composite trending score (0-100)

    # Metadata for LLM context
    timestamp_utc: str = ""              # ISO format timestamp
    rank: int = 0                        # Trending rank (1 = most trending)

    def __post_init__(self):
        """Calculate derived metrics after initialization."""
        if self.open_price > 0:
            self.volatility_percent = ((self.high_price - self.low_price) / self.open_price) * 100


@dataclass
class TrendingSnapshot:
    """
    A point-in-time snapshot of trending cryptocurrencies.

    Designed for LLM context injection with rich metadata.
    """
    timestamp_utc: str
    snapshot_id: str
    top_trending: list = field(default_factory=list)
    total_symbols_analyzed: int = 0
    filter_criteria: str = ""

    def to_llm_context(self) -> str:
        """
        Generate LLM-friendly context string for prompt injection.

        Returns:
            Formatted string suitable for LLM context window.
        """
        lines = [
            f"=== Binance Trending Crypto Snapshot ===",
            f"Timestamp: {self.timestamp_utc}",
            f"Symbols Analyzed: {self.total_symbols_analyzed}",
            f"Filter: {self.filter_criteria}",
            f"",
            f"Top {len(self.top_trending)} Trending Cryptocurrencies:",
            f"-" * 50,
        ]

        for ticker in self.top_trending:
            lines.extend([
                f"",
                f"#{ticker.rank} {ticker.base_asset}",
                f"  Price: ${ticker.current_price:,.4f}",
                f"  24h Change: {ticker.price_change_percent:+.2f}%",
                f"  24h Volume: ${ticker.quote_volume:,.0f}",
                f"  Trades: {ticker.trade_count:,}",
                f"  Volatility: {ticker.volatility_percent:.2f}%",
                f"  Trending Score: {ticker.trending_score:.2f}/100",
            ])

        return "\n".join(lines)


# =============================================================================
# Trending Score Calculator
# =============================================================================

class TrendingScoreCalculator:
    """
    Calculates composite trending scores using normalized metrics.

    The scoring algorithm normalizes each metric to a 0-100 scale,
    then applies configurable weights to produce a final score.

    This approach allows LLMs to understand relative trending strength
    across different cryptocurrencies regardless of absolute values.
    """

    def __init__(self, config: Config = Config):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)

    def calculate_scores(self, tickers: list[TickerData]) -> list[TickerData]:
        """
        Calculate trending scores for all tickers.

        Args:
            tickers: List of TickerData objects with raw metrics.

        Returns:
            Same list with trending_score populated, sorted by score descending.
        """
        if not tickers:
            return []

        # Extract metrics for normalization
        price_changes = [abs(t.price_change_percent) for t in tickers]
        volumes = [t.quote_volume for t in tickers]
        trade_counts = [t.trade_count for t in tickers]
        volatilities = [t.volatility_percent for t in tickers]

        # Calculate min/max for normalization
        metrics = {
            'price_change': (min(price_changes), max(price_changes)),
            'volume': (min(volumes), max(volumes)),
            'trade_count': (min(trade_counts), max(trade_counts)),
            'volatility': (min(volatilities), max(volatilities)),
        }

        # Calculate scores
        for ticker in tickers:
            ticker.trending_score = self._compute_score(ticker, metrics)

        # Sort by trending score (descending)
        tickers.sort(key=lambda t: t.trending_score, reverse=True)

        # Assign ranks
        for rank, ticker in enumerate(tickers, start=1):
            ticker.rank = rank

        return tickers

    def _compute_score(self, ticker: TickerData, metrics: dict) -> float:
        """
        Compute weighted trending score for a single ticker.

        Args:
            ticker: TickerData object.
            metrics: Dict with (min, max) tuples for each metric.

        Returns:
            Trending score between 0 and 100.
        """
        # Normalize each metric to 0-100 scale
        norm_price_change = self._normalize(
            abs(ticker.price_change_percent),
            metrics['price_change'][0],
            metrics['price_change'][1]
        )

        norm_volume = self._normalize(
            ticker.quote_volume,
            metrics['volume'][0],
            metrics['volume'][1]
        )

        norm_trade_count = self._normalize(
            ticker.trade_count,
            metrics['trade_count'][0],
            metrics['trade_count'][1]
        )

        norm_volatility = self._normalize(
            ticker.volatility_percent,
            metrics['volatility'][0],
            metrics['volatility'][1]
        )

        # Apply weights
        score = (
            norm_price_change * self.config.WEIGHT_PRICE_CHANGE +
            norm_volume * self.config.WEIGHT_VOLUME +
            norm_trade_count * self.config.WEIGHT_TRADE_COUNT +
            norm_volatility * self.config.WEIGHT_VOLATILITY
        )

        return round(score, 2)

    @staticmethod
    def _normalize(value: float, min_val: float, max_val: float) -> float:
        """
        Normalize a value to 0-100 scale.

        Args:
            value: The value to normalize.
            min_val: Minimum value in the dataset.
            max_val: Maximum value in the dataset.

        Returns:
            Normalized value between 0 and 100.
        """
        if max_val == min_val:
            return 50.0  # Neutral score if all values are the same
        return ((value - min_val) / (max_val - min_val)) * 100


# =============================================================================
# CSV Writer
# =============================================================================

class CSVWriter:
    """
    Writes trending data to CSV files in LLM-consumable format.

    Output format is designed for:
    1. Direct ingestion by data analysis tools
    2. Context injection into LLM prompts
    3. Time-series analysis for trading signals
    """

    # CSV columns with LLM-friendly headers
    COLUMNS = [
        'timestamp_utc',
        'rank',
        'symbol',
        'base_asset',
        'current_price_usd',
        'price_change_24h_percent',
        'volume_24h_usd',
        'trade_count_24h',
        'volatility_percent',
        'trending_score',
        'high_24h',
        'low_24h',
    ]

    def __init__(self, output_dir: str = Config.OUTPUT_DIR):
        self.output_dir = output_dir
        self.logger = logging.getLogger(self.__class__.__name__)
        self._ensure_output_dir()

    def _ensure_output_dir(self):
        """Create output directory if it doesn't exist."""
        if not os.path.exists(self.output_dir):
            os.makedirs(self.output_dir)
            self.logger.info(f"Created output directory: {self.output_dir}")

    def write_snapshot(self, snapshot: TrendingSnapshot) -> str:
        """
        Write a trending snapshot to CSV.

        Args:
            snapshot: TrendingSnapshot object with top trending tickers.

        Returns:
            Path to the written CSV file.
        """
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        filename = Config.OUTPUT_FILENAME.format(timestamp=timestamp)
        filepath = os.path.join(self.output_dir, filename)

        with open(filepath, 'w', newline='', encoding='utf-8') as csvfile:
            writer = csv.writer(csvfile)

            # Write header
            writer.writerow(self.COLUMNS)

            # Write data rows
            for ticker in snapshot.top_trending:
                row = [
                    ticker.timestamp_utc,
                    ticker.rank,
                    ticker.symbol,
                    ticker.base_asset,
                    f"{ticker.current_price:.8f}",
                    f"{ticker.price_change_percent:.4f}",
                    f"{ticker.quote_volume:.2f}",
                    ticker.trade_count,
                    f"{ticker.volatility_percent:.4f}",
                    f"{ticker.trending_score:.2f}",
                    f"{ticker.high_price:.8f}",
                    f"{ticker.low_price:.8f}",
                ]
                writer.writerow(row)

        self.logger.info(f"Wrote snapshot to: {filepath}")
        return filepath


# =============================================================================
# WebSocket Client
# =============================================================================

class BinanceWebSocketClient:
    """
    Asynchronous WebSocket client for Binance streaming data.

    Connects to Binance WebSocket API and processes real-time
    ticker data for trending analysis.
    """

    def __init__(self, config: Config = Config):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)
        self.calculator = TrendingScoreCalculator(config)
        self.writer = CSVWriter(config.OUTPUT_DIR)
        self._running = False
        self._latest_snapshot: Optional[TrendingSnapshot] = None

    @property
    def ws_url(self) -> str:
        """Construct full WebSocket URL."""
        return f"{self.config.WS_BASE_URL}/ws/{self.config.WS_STREAM}"

    async def connect_and_stream(self):
        """
        Main entry point: connect to WebSocket and process stream.

        This method:
        1. Establishes WebSocket connection
        2. Receives ticker data
        3. Processes and ranks trending cryptos
        4. Saves periodic snapshots to CSV
        """
        self._running = True
        start_time = asyncio.get_event_loop().time()
        last_save_time = start_time

        self.logger.info(f"Connecting to: {self.ws_url}")

        try:
            async with websockets.connect(
                self.ws_url,
                ping_interval=20,
                ping_timeout=10,
                close_timeout=5,
            ) as websocket:
                self.logger.info("Connected to Binance WebSocket")

                while self._running:
                    # Check runtime limit
                    current_time = asyncio.get_event_loop().time()
                    if (self.config.MAX_RUNTIME_SECONDS and
                        current_time - start_time >= self.config.MAX_RUNTIME_SECONDS):
                        self.logger.info("Max runtime reached, stopping...")
                        break

                    try:
                        # Receive message with timeout
                        message = await asyncio.wait_for(
                            websocket.recv(),
                            timeout=30
                        )

                        # Process the ticker data
                        snapshot = self._process_message(message)

                        if snapshot:
                            self._latest_snapshot = snapshot

                            # Save at intervals
                            if current_time - last_save_time >= self.config.UPDATE_INTERVAL_SECONDS:
                                self._save_and_display(snapshot)
                                last_save_time = current_time

                    except asyncio.TimeoutError:
                        self.logger.warning("No data received for 30s, reconnecting...")
                        break

        except websockets.exceptions.ConnectionClosed as e:
            self.logger.error(f"Connection closed: {e}")
        except Exception as e:
            self.logger.error(f"WebSocket error: {e}")
        finally:
            # Save final snapshot if available
            if self._latest_snapshot:
                self._save_and_display(self._latest_snapshot)

    def _process_message(self, message: str) -> Optional[TrendingSnapshot]:
        """
        Process incoming WebSocket message.

        Args:
            message: Raw JSON message from WebSocket.

        Returns:
            TrendingSnapshot if processing successful, None otherwise.
        """
        try:
            data = json.loads(message)

            # Parse all tickers
            tickers = []
            for item in data:
                ticker = self._parse_ticker(item)
                if ticker and self._passes_filter(ticker):
                    tickers.append(ticker)

            if not tickers:
                return None

            # Calculate trending scores
            scored_tickers = self.calculator.calculate_scores(tickers)

            # Get top N
            top_trending = scored_tickers[:self.config.TOP_N]

            # Create snapshot
            timestamp = datetime.now(timezone.utc).isoformat()
            snapshot = TrendingSnapshot(
                timestamp_utc=timestamp,
                snapshot_id=datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"),
                top_trending=top_trending,
                total_symbols_analyzed=len(tickers),
                filter_criteria=f"{self.config.QUOTE_ASSET} pairs, min volume ${self.config.MIN_VOLUME_USD:,}"
            )

            return snapshot

        except json.JSONDecodeError as e:
            self.logger.error(f"JSON parse error: {e}")
            return None
        except Exception as e:
            self.logger.error(f"Processing error: {e}")
            return None

    def _parse_ticker(self, data: dict) -> Optional[TickerData]:
        """
        Parse raw ticker data from Binance format.

        Binance ticker fields:
            s: symbol
            p: price change
            P: price change percent
            w: weighted avg price
            c: last price
            Q: last quantity
            o: open price
            h: high price
            l: low price
            v: volume (base asset)
            q: quote volume
            O: open time
            C: close time
            n: number of trades

        Args:
            data: Raw ticker dict from Binance.

        Returns:
            TickerData object or None if parsing fails.
        """
        try:
            symbol = data['s']

            # Extract base and quote assets
            # Most USDT pairs end with USDT
            quote_asset = self.config.QUOTE_ASSET
            if symbol.endswith(quote_asset):
                base_asset = symbol[:-len(quote_asset)]
            else:
                base_asset = symbol

            timestamp = datetime.now(timezone.utc).isoformat()

            return TickerData(
                symbol=symbol,
                base_asset=base_asset,
                quote_asset=quote_asset,
                current_price=float(data['c']),
                price_change_percent=float(data['P']),
                high_price=float(data['h']),
                low_price=float(data['l']),
                open_price=float(data['o']),
                volume=float(data['v']),
                quote_volume=float(data['q']),
                trade_count=int(data['n']),
                timestamp_utc=timestamp,
            )

        except (KeyError, ValueError) as e:
            self.logger.debug(f"Failed to parse ticker: {e}")
            return None

    def _passes_filter(self, ticker: TickerData) -> bool:
        """
        Check if ticker passes filtering criteria.

        Args:
            ticker: TickerData to evaluate.

        Returns:
            True if ticker should be included in analysis.
        """
        # Must be a USDT pair
        if not ticker.symbol.endswith(self.config.QUOTE_ASSET):
            return False

        # Must meet minimum volume
        if ticker.quote_volume < self.config.MIN_VOLUME_USD:
            return False

        # Filter out stablecoins and wrapped tokens
        excluded_bases = {'USDC', 'BUSD', 'DAI', 'TUSD', 'USDP', 'FDUSD', 'WBTC', 'WETH'}
        if ticker.base_asset in excluded_bases:
            return False

        return True

    def _save_and_display(self, snapshot: TrendingSnapshot):
        """Save snapshot to CSV and display to console."""
        # Save to CSV
        filepath = self.writer.write_snapshot(snapshot)

        # Display to console
        print("\n" + "=" * 60)
        print(snapshot.to_llm_context())
        print("=" * 60)
        print(f"\nSaved to: {filepath}")

    def stop(self):
        """Signal the client to stop."""
        self._running = False
        self.logger.info("Stop signal received")


# =============================================================================
# Main Entry Point
# =============================================================================

def setup_logging():
    """Configure logging for the application."""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )


def main():
    """
    Main entry point for the Binance Trending Tracker.

    Usage:
        python binance_trending_tracker.py

    The script will:
    1. Connect to Binance WebSocket
    2. Stream real-time ticker data
    3. Calculate trending scores
    4. Save top 5 trending to CSV every 60 seconds
    5. Run for 5 minutes (configurable)

    Output files are saved to: ./data/trending_crypto_YYYYMMDD_HHMMSS.csv
    """
    setup_logging()
    logger = logging.getLogger("main")

    print("""
╔══════════════════════════════════════════════════════════════╗
║        Binance Trending Cryptocurrency Tracker               ║
║        For AI-Driven Trading Tools & LLM Integration         ║
╠══════════════════════════════════════════════════════════════╣
║  Stream: !ticker@arr (24hr statistics for all symbols)       ║
║  Filter: USDT pairs with >$1M daily volume                   ║
║  Output: CSV files in ./data/ directory                      ║
║                                                              ║
║  Press Ctrl+C to stop gracefully                             ║
╚══════════════════════════════════════════════════════════════╝
    """)

    client = BinanceWebSocketClient()

    # Handle graceful shutdown
    def signal_handler(sig, frame):
        logger.info("Shutting down...")
        client.stop()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Run the client
    try:
        asyncio.run(client.connect_and_stream())
    except KeyboardInterrupt:
        logger.info("Interrupted by user")

    logger.info("Tracker stopped")
    print("\nThank you for using Binance Trending Tracker!")


if __name__ == "__main__":
    main()
