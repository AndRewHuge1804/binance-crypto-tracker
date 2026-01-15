#!/usr/bin/env python3
"""
LLM Trading Integration Module
==============================

Utilities for integrating Binance trending data with Large Language Models
for AI-driven trading analysis and decision support.

This module provides:
1. CSV data loading and formatting for LLM context
2. Prompt templates for trading analysis
3. Example integrations with OpenAI and Anthropic APIs

Usage:
    from llm_trading_integration import TradingContextBuilder, PromptTemplates

    # Load latest trending data
    builder = TradingContextBuilder()
    context = builder.load_latest_snapshot()

    # Generate analysis prompt
    prompt = PromptTemplates.market_analysis(context)

    # Send to your preferred LLM...
"""

import csv
import glob
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Optional


# =============================================================================
# Data Structures
# =============================================================================

@dataclass
class CryptoDataPoint:
    """Single cryptocurrency data point for LLM context."""
    rank: int
    symbol: str
    base_asset: str
    price_usd: float
    price_change_24h: float
    volume_24h_usd: float
    trade_count: int
    volatility: float
    trending_score: float

    def to_context_string(self) -> str:
        """Format as LLM-readable string."""
        direction = "📈" if self.price_change_24h > 0 else "📉"
        return (
            f"#{self.rank} {self.base_asset}: "
            f"${self.price_usd:,.4f} ({self.price_change_24h:+.2f}% {direction}) | "
            f"Vol: ${self.volume_24h_usd:,.0f} | "
            f"Trades: {self.trade_count:,} | "
            f"Score: {self.trending_score:.1f}/100"
        )


@dataclass
class TradingContext:
    """Complete trading context for LLM injection."""
    timestamp: str
    data_points: list
    total_analyzed: int = 0

    def to_llm_context(self) -> str:
        """Generate formatted context for LLM prompt injection."""
        lines = [
            "=" * 60,
            "REAL-TIME BINANCE TRENDING DATA",
            "=" * 60,
            f"Timestamp: {self.timestamp}",
            f"Data Source: Binance WebSocket (!ticker@arr stream)",
            f"Filter: USDT pairs, >$1M 24h volume",
            "",
            "TOP TRENDING CRYPTOCURRENCIES:",
            "-" * 40,
        ]

        for dp in self.data_points:
            lines.append(dp.to_context_string())

        lines.extend([
            "-" * 40,
            "",
            "SCORING METHODOLOGY:",
            "- 30% Price Change (momentum)",
            "- 30% Volume (liquidity/interest)",
            "- 20% Trade Count (activity)",
            "- 20% Volatility (opportunity)",
            "=" * 60,
        ])

        return "\n".join(lines)


# =============================================================================
# Context Builder
# =============================================================================

class TradingContextBuilder:
    """
    Builds LLM-ready trading context from CSV snapshots.

    This class handles:
    - Finding the latest CSV snapshot
    - Parsing CSV data into structured format
    - Generating LLM-consumable context strings
    """

    def __init__(self, data_dir: str = "data"):
        self.data_dir = data_dir

    def load_latest_snapshot(self) -> Optional[TradingContext]:
        """
        Load the most recent trending snapshot.

        Returns:
            TradingContext object or None if no data found.
        """
        # Find all CSV files
        pattern = os.path.join(self.data_dir, "trending_crypto_*.csv")
        files = glob.glob(pattern)

        if not files:
            print(f"No snapshot files found in {self.data_dir}/")
            return None

        # Get most recent file
        latest_file = max(files, key=os.path.getmtime)
        return self.load_snapshot(latest_file)

    def load_snapshot(self, filepath: str) -> Optional[TradingContext]:
        """
        Load a specific snapshot file.

        Args:
            filepath: Path to CSV file.

        Returns:
            TradingContext object.
        """
        data_points = []
        timestamp = None

        with open(filepath, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)

            for row in reader:
                if timestamp is None:
                    timestamp = row['timestamp_utc']

                dp = CryptoDataPoint(
                    rank=int(row['rank']),
                    symbol=row['symbol'],
                    base_asset=row['base_asset'],
                    price_usd=float(row['current_price_usd']),
                    price_change_24h=float(row['price_change_24h_percent']),
                    volume_24h_usd=float(row['volume_24h_usd']),
                    trade_count=int(row['trade_count_24h']),
                    volatility=float(row['volatility_percent']),
                    trending_score=float(row['trending_score']),
                )
                data_points.append(dp)

        return TradingContext(
            timestamp=timestamp or datetime.now().isoformat(),
            data_points=data_points,
        )

    def load_all_snapshots(self) -> list:
        """Load all available snapshots for time-series analysis."""
        pattern = os.path.join(self.data_dir, "trending_crypto_*.csv")
        files = sorted(glob.glob(pattern))

        return [self.load_snapshot(f) for f in files if f]


# =============================================================================
# Prompt Templates
# =============================================================================

class PromptTemplates:
    """
    Pre-built prompt templates for common trading analysis tasks.

    These templates are designed to elicit useful trading insights
    from LLMs when combined with trending data context.
    """

    @staticmethod
    def market_analysis(context: TradingContext) -> str:
        """
        Generate a market analysis prompt.

        Args:
            context: TradingContext with current data.

        Returns:
            Complete prompt string for LLM.
        """
        return f"""You are an expert cryptocurrency market analyst. Analyze the following real-time trending data from Binance and provide actionable insights.

{context.to_llm_context()}

Based on this data, please provide:

1. **Market Sentiment Summary**: What does the trending data suggest about current market conditions?

2. **Top Opportunity**: Which cryptocurrency shows the most promising setup and why?

3. **Risk Assessment**: What risks should traders be aware of based on volatility and volume patterns?

4. **Key Observations**: Any notable patterns or anomalies in the data?

Keep your analysis concise, data-driven, and actionable."""

    @staticmethod
    def trading_signal(context: TradingContext, risk_tolerance: str = "moderate") -> str:
        """
        Generate a trading signal analysis prompt.

        Args:
            context: TradingContext with current data.
            risk_tolerance: "low", "moderate", or "high"

        Returns:
            Complete prompt string for LLM.
        """
        return f"""You are a quantitative trading analyst. Based on the following Binance trending data, suggest potential trading opportunities.

{context.to_llm_context()}

RISK TOLERANCE: {risk_tolerance.upper()}

For each of the top 3 trending cryptocurrencies, provide:

1. **Signal**: BUY / SELL / HOLD
2. **Confidence**: High / Medium / Low
3. **Rationale**: 1-2 sentences explaining why
4. **Key Level**: Important price level to watch

Format as a structured analysis. Be specific and quantitative where possible."""

    @staticmethod
    def portfolio_allocation(context: TradingContext, portfolio_size_usd: float = 10000) -> str:
        """
        Generate a portfolio allocation prompt.

        Args:
            context: TradingContext with current data.
            portfolio_size_usd: Total portfolio value.

        Returns:
            Complete prompt string for LLM.
        """
        return f"""You are a portfolio manager specializing in cryptocurrency. Given the following trending data and a portfolio of ${portfolio_size_usd:,.0f}, suggest an allocation strategy.

{context.to_llm_context()}

CONSTRAINTS:
- Maximum 5 positions
- No single position >30% of portfolio
- Maintain at least 20% in stablecoins/cash
- Consider correlation between assets

Provide:
1. Recommended allocation (asset, %, dollar amount)
2. Entry strategy for each position
3. Stop-loss levels
4. Overall portfolio risk rating

Be specific with numbers and percentages."""

    @staticmethod
    def comparative_analysis(context: TradingContext) -> str:
        """
        Generate a comparative analysis prompt between trending assets.

        Args:
            context: TradingContext with current data.

        Returns:
            Complete prompt string for LLM.
        """
        return f"""You are a cryptocurrency research analyst. Compare and contrast the top trending cryptocurrencies based on the following data.

{context.to_llm_context()}

Create a comparative analysis covering:

1. **Momentum Comparison**: Which assets show strongest/weakest momentum and why?

2. **Volume Analysis**: What does relative volume tell us about institutional interest?

3. **Volatility Assessment**: Risk/reward profiles based on volatility data

4. **Correlation Insights**: Which assets might be moving together and why?

5. **Ranking Justification**: Do you agree with the trending scores? Why or why not?

Provide specific data points to support your analysis."""


# =============================================================================
# Example LLM Integration Functions
# =============================================================================

def example_openai_integration(context: TradingContext, api_key: str) -> str:
    """
    Example: Send trading context to OpenAI for analysis.

    Args:
        context: TradingContext object.
        api_key: OpenAI API key.

    Returns:
        LLM response string.
    """
    try:
        from openai import OpenAI
    except ImportError:
        return "OpenAI library not installed. Run: pip install openai"

    client = OpenAI(api_key=api_key)

    prompt = PromptTemplates.market_analysis(context)

    response = client.chat.completions.create(
        model="gpt-4-turbo-preview",
        messages=[
            {"role": "system", "content": "You are an expert cryptocurrency analyst."},
            {"role": "user", "content": prompt}
        ],
        temperature=0.7,
        max_tokens=1000
    )

    return response.choices[0].message.content


def example_anthropic_integration(context: TradingContext, api_key: str) -> str:
    """
    Example: Send trading context to Anthropic Claude for analysis.

    Args:
        context: TradingContext object.
        api_key: Anthropic API key.

    Returns:
        LLM response string.
    """
    try:
        import anthropic
    except ImportError:
        return "Anthropic library not installed. Run: pip install anthropic"

    client = anthropic.Anthropic(api_key=api_key)

    prompt = PromptTemplates.market_analysis(context)

    response = client.messages.create(
        model="claude-sonnet-4-20250514",
        max_tokens=1000,
        messages=[
            {"role": "user", "content": prompt}
        ]
    )

    return response.content[0].text


# =============================================================================
# CLI Demo
# =============================================================================

def main():
    """Demo: Load latest snapshot and display LLM-ready context."""
    print("=" * 60)
    print("LLM Trading Integration Demo")
    print("=" * 60)

    builder = TradingContextBuilder()
    context = builder.load_latest_snapshot()

    if context is None:
        print("\nNo data found. Run binance_trending_tracker.py first to generate data.")
        print("\nUsage:")
        print("  1. python binance_trending_tracker.py  # Generate data")
        print("  2. python llm_trading_integration.py   # View LLM context")
        return

    print("\n📊 LOADED TRENDING DATA:\n")
    print(context.to_llm_context())

    print("\n" + "=" * 60)
    print("EXAMPLE PROMPTS AVAILABLE:")
    print("=" * 60)
    print("""
    from llm_trading_integration import TradingContextBuilder, PromptTemplates

    builder = TradingContextBuilder()
    context = builder.load_latest_snapshot()

    # Generate different analysis prompts:
    prompt1 = PromptTemplates.market_analysis(context)
    prompt2 = PromptTemplates.trading_signal(context, risk_tolerance="high")
    prompt3 = PromptTemplates.portfolio_allocation(context, portfolio_size_usd=50000)
    prompt4 = PromptTemplates.comparative_analysis(context)

    # Then send to your LLM of choice...
    """)


if __name__ == "__main__":
    main()
