# ============================================================================
# FILE 5: data_fetcher.py
# ============================================================================
"""
Fetches and processes Bank Nifty historical data
"""

import pandas as pd
from datetime import datetime, timedelta
from kiteconnect.exceptions import TokenException, NetworkException
import config
from indicators import TechnicalIndicators
from database import DatabaseManager
from logger import get_logger

logger = get_logger(__name__)


class BankNiftyDataFetcher:
    """Fetches and processes Bank Nifty historical data"""

    def __init__(self, kite_instance):
        self.kite = kite_instance
        self.instrument_token = config.INSTRUMENT_TOKEN
        self.indicators = TechnicalIndicators()
        self.db = DatabaseManager()

    def fetch_historical_data(self, from_date, to_date, interval=None):
        """Fetch historical data for given date range with error handling"""
        interval = interval or config.DATA_INTERVAL

        try:
            logger.info(f"Fetching data from {from_date} to {to_date}...")

            data = self.kite.historical_data(
                instrument_token=self.instrument_token,
                from_date=from_date,
                to_date=to_date,
                interval=interval
            )

            if data:
                df = pd.DataFrame(data)
                logger.info(f"✓ Fetched {len(df)} candles")
                return df
            else:
                logger.warning("No data received")
                return pd.DataFrame()

        except TokenException as e:
            logger.error(f"Token expired or invalid: {e}")
            logger.error("Please run the login flow again to get a new token.")
            raise
        except NetworkException as e:
            logger.error(f"Network error while fetching data: {e}")
            logger.warning("Please check your internet connection and try again.")
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error fetching data: {e}")
            return pd.DataFrame()

    def fetch_last_n_years(self, years=2):
        """Fetch data for last N years in chunks"""
        end_date = datetime.now()
        start_date = end_date - timedelta(days=years * 365)

        all_data = []
        current_date = start_date

        # Fetch in chunks
        while current_date < end_date:
            chunk_end = min(current_date + timedelta(days=config.CHUNK_DAYS), end_date)

            df = self.fetch_historical_data(
                from_date=current_date,
                to_date=chunk_end
            )

            if not df.empty:
                all_data.append(df)

            current_date = chunk_end

        if all_data:
            combined_df = pd.concat(all_data, ignore_index=True)
            combined_df = combined_df.drop_duplicates(subset=['date'])
            return combined_df
        else:
            return pd.DataFrame()

    def process_data(self, df):
        """Add RSI, signals, and PnL to dataframe"""
        if df.empty:
            logger.warning("No data to process!")
            return df, 0

        logger.info("Processing data...")

        # Calculate RSI
        df['rsi'] = self.indicators.calculate_rsi(df)
        logger.info("✓ RSI calculated")

        # Generate signals
        df['signal'] = self.indicators.generate_signals(df, rsi_oversold=config.RSI_OVERSOLD, rsi_overbought=config.RSI_OVERBOUGHT)
        logger.info("✓ Trading signals generated")

        # Generate Returns
        df["returns"] = self.indicators.calculate_returns(df)

        # Calculate PnL
        df['pnl'] = self.indicators.calculate_pnl(df)
        PnL = df['pnl'].sum()
        logger.info("✓ PnL calculated")

        return df, PnL

    def save_to_database(self, df):
        """Save processed data to SQL database"""
        if df.empty:
            logger.warning("No data to save!")
            return

        self.db.save_data(df)

    def load_from_database(self, from_date=None, to_date=None):
        """Load data from SQL database"""
        return self.db.load_data(from_date, to_date)

    def show_stats(self):
        """Display database statistics"""
        stats = self.db.get_stats()

        print("\n" + "=" * 50)
        print("DATABASE STATISTICS")
        print("=" * 50)
        print(f"Total Records: {stats['total_records']}")
        print(f"Date Range: {stats['date_range'][0]} to {stats['date_range'][1]}")
        print(f"Total PnL: ₹{stats['total_pnl']:.2f}")
        print(f"BUY Signals: {stats['buy_signals']}")
        print(f"SELL Signals: {stats['sell_signals']}")
        print("=" * 50)
