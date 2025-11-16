#!/usr/bin/env python3
# ============================================================================
# FILE: run_backtests.py
# ============================================================================
"""
Run backtests on historical Bank Nifty data

This script loads data from the database and runs various trading strategies
to generate backtest reports.
"""

import os
from datetime import datetime
import pandas as pd
from backtesting import Backtest, Strategy
from backtesting.lib import crossover
import config
from database import DatabaseManager
from logger import get_logger

logger = get_logger(__name__)


class RSIStrategy(Strategy):
    """RSI-based trading strategy"""

    rsi_period = config.RSI_PERIOD
    rsi_oversold = config.RSI_OVERSOLD
    rsi_overbought = config.RSI_OVERBOUGHT

    def init(self):
        """Initialize strategy indicators"""
        # RSI should already be in the data
        self.rsi = self.I(lambda: self.data.rsi, name='RSI')

    def next(self):
        """Execute strategy logic for each bar"""
        # Buy when RSI crosses below oversold threshold
        if crossover(self.rsi_oversold, self.rsi):
            if not self.position:
                self.buy()

        # Sell when RSI crosses above overbought threshold
        elif crossover(self.rsi, self.rsi_overbought):
            if self.position:
                self.position.close()


class BollingerBandsStrategy(Strategy):
    """Bollinger Bands mean reversion strategy"""

    bb_period = 20
    bb_std = 2

    def init(self):
        """Initialize Bollinger Bands"""
        close = self.data.Close

        # Calculate Bollinger Bands
        sma = pd.Series(close).rolling(self.bb_period).mean()
        std = pd.Series(close).rolling(self.bb_period).std()

        self.bb_upper = self.I(lambda: sma + (self.bb_std * std), name='BB_Upper')
        self.bb_lower = self.I(lambda: sma - (self.bb_std * std), name='BB_Lower')
        self.bb_middle = self.I(lambda: sma, name='BB_Middle')

    def next(self):
        """Execute strategy logic"""
        # Buy when price touches lower band
        if self.data.Close[-1] <= self.bb_lower[-1]:
            if not self.position:
                self.buy()

        # Sell when price touches upper band
        elif self.data.Close[-1] >= self.bb_upper[-1]:
            if self.position:
                self.position.close()


class ComboStrategy(Strategy):
    """Combined RSI and Bollinger Bands strategy"""

    rsi_period = config.RSI_PERIOD
    rsi_oversold = config.RSI_OVERSOLD
    rsi_overbought = config.RSI_OVERBOUGHT
    bb_period = 20
    bb_std = 2

    def init(self):
        """Initialize indicators"""
        # RSI
        self.rsi = self.I(lambda: self.data.rsi, name='RSI')

        # Bollinger Bands
        close = self.data.Close
        sma = pd.Series(close).rolling(self.bb_period).mean()
        std = pd.Series(close).rolling(self.bb_period).std()

        self.bb_upper = self.I(lambda: sma + (self.bb_std * std), name='BB_Upper')
        self.bb_lower = self.I(lambda: sma - (self.bb_std * std), name='BB_Lower')

    def next(self):
        """Execute strategy logic"""
        # Buy when RSI is oversold AND price is at lower BB
        if self.rsi[-1] <= self.rsi_oversold and self.data.Close[-1] <= self.bb_lower[-1]:
            if not self.position:
                self.buy()

        # Sell when RSI is overbought AND price is at upper BB
        elif self.rsi[-1] >= self.rsi_overbought and self.data.Close[-1] >= self.bb_upper[-1]:
            if self.position:
                self.position.close()


def load_data_for_backtest():
    """Load data from database and prepare for backtesting"""
    logger.info("Loading data from database...")

    db = DatabaseManager()
    df = db.load_data()

    if df.empty:
        logger.error("No data available in database. Please run main.py first.")
        return None

    # Prepare data for backtesting.py format
    # Requires columns: Open, High, Low, Close, Volume
    df['date'] = pd.to_datetime(df['date'])
    df = df.set_index('date')

    # Rename columns to match backtesting.py requirements
    df = df.rename(columns={
        'open': 'Open',
        'high': 'High',
        'low': 'Low',
        'close': 'Close',
        'volume': 'Volume'
    })

    # Keep RSI for strategies that use it
    df['rsi'] = df.get('rsi', 50)  # Default to 50 if not present

    logger.info(f"Loaded {len(df)} records for backtesting")
    logger.info(f"Date range: {df.index.min()} to {df.index.max()}")

    return df


def run_backtest(strategy_class, data, strategy_name):
    """Run a single backtest and save results"""
    logger.info(f"\n{'='*60}")
    logger.info(f"Running {strategy_name}")
    logger.info(f"{'='*60}")

    # Initialize backtest
    bt = Backtest(
        data,
        strategy_class,
        cash=100000,
        commission=0.002,  # 0.2% commission
        exclusive_orders=True
    )

    # Run backtest
    stats = bt.run()

    # Print results
    logger.info(f"\n{strategy_name} Results:")
    logger.info(f"{'─'*60}")
    logger.info(f"Total Return:     {stats['Return [%]']:.2f}%")
    logger.info(f"Sharpe Ratio:     {stats['Sharpe Ratio']:.2f}")
    logger.info(f"Max Drawdown:     {stats['Max. Drawdown [%]']:.2f}%")
    logger.info(f"Win Rate:         {stats['Win Rate [%]']:.2f}%")
    logger.info(f"Total Trades:     {stats['# Trades']}")
    logger.info(f"{'─'*60}")

    # Create reports directory if it doesn't exist
    os.makedirs('reports', exist_ok=True)

    # Save HTML report
    filename = f"reports/{strategy_name.lower().replace(' ', '_')}.html"
    bt.plot(filename=filename, open_browser=False)
    logger.info(f"✓ Saved report to {filename}")

    return stats


def main():
    """Main function to run all backtests"""
    logger.info("=" * 60)
    logger.info("BANK NIFTY BACKTESTING SUITE")
    logger.info("=" * 60)

    # Load data
    data = load_data_for_backtest()

    if data is None:
        logger.error("Failed to load data. Exiting.")
        return

    # Run backtests
    strategies = [
        (RSIStrategy, "RSI Strategy"),
        (BollingerBandsStrategy, "Bollinger Bands Strategy"),
        (ComboStrategy, "Combined RSI+BB Strategy")
    ]

    results = {}

    for strategy_class, strategy_name in strategies:
        try:
            stats = run_backtest(strategy_class, data, strategy_name)
            results[strategy_name] = stats
        except Exception as e:
            logger.error(f"Error running {strategy_name}: {e}")

    # Summary
    logger.info(f"\n{'='*60}")
    logger.info("SUMMARY")
    logger.info(f"{'='*60}")

    for name, stats in results.items():
        logger.info(f"\n{name}:")
        logger.info(f"  Return: {stats['Return [%]']:.2f}%")
        logger.info(f"  Sharpe: {stats['Sharpe Ratio']:.2f}")
        logger.info(f"  Max DD: {stats['Max. Drawdown [%]']:.2f}%")

    logger.info(f"\n{'='*60}")
    logger.info("All reports saved to ./reports directory")
    logger.info(f"{'='*60}")


if __name__ == "__main__":
    main()
