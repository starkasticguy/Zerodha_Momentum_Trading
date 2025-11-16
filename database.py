# ============================================================================
# FILE 4: database.py
# ============================================================================
"""
SQL database operations for storing and retrieving data
"""

import sqlite3
import pandas as pd
import config
from logger import get_logger

logger = get_logger(__name__)


class DatabaseManager:
    """Handles all SQL database operations"""

    def __init__(self, db_name=None):
        self.db_name = db_name or config.DATABASE_NAME
        self.conn = None
        self.create_table()

    def connect(self):
        """Establish database connection"""
        self.conn = sqlite3.connect(self.db_name)
        return self.conn

    def create_table(self):
        """Create table if it doesn't exist"""
        conn = self.connect()
        cursor = conn.cursor()

        cursor.execute('''
            CREATE TABLE IF NOT EXISTS banknifty_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                date TIMESTAMP UNIQUE,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                returns REAL,
                volume INTEGER,
                rsi REAL,
                signal TEXT,
                pnl REAL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        conn.commit()
        conn.close()
        logger.info("✓ Database table ready")

    def save_data(self, df):
        """Save dataframe to SQL database using UPSERT to handle duplicates"""
        conn = self.connect()

        try:
            # Prepare data for insertion
            cursor = conn.cursor()

            for _, row in df.iterrows():
                cursor.execute('''
                    INSERT INTO banknifty_data
                    (date, open, high, low, close, returns, volume, rsi, signal, pnl)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(date) DO UPDATE SET
                        open = excluded.open,
                        high = excluded.high,
                        low = excluded.low,
                        close = excluded.close,
                        returns = excluded.returns,
                        volume = excluded.volume,
                        rsi = excluded.rsi,
                        signal = excluded.signal,
                        pnl = excluded.pnl
                ''', (
                    row.get('date'),
                    row.get('open'),
                    row.get('high'),
                    row.get('low'),
                    row.get('close'),
                    row.get('returns'),
                    row.get('volume'),
                    row.get('rsi'),
                    row.get('signal'),
                    row.get('pnl')
                ))

            conn.commit()
            logger.info(f"✓ Saved {len(df)} records to database")
            logger.info(f"  Database: {self.db_name}")

        except Exception as e:
            conn.rollback()
            logger.error(f"Error saving to database: {e}")
            raise
        finally:
            conn.close()

    def load_data(self, from_date=None, to_date=None):
        """Load data from SQL database using parameterized queries"""
        conn = self.connect()

        query = "SELECT * FROM banknifty_data"
        params = []
        conditions = []

        if from_date:
            conditions.append("date >= ?")
            params.append(from_date)
        if to_date:
            conditions.append("date <= ?")
            params.append(to_date)

        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        query += " ORDER BY date"

        df = pd.read_sql_query(query, conn, params=params)
        conn.close()

        if not df.empty:
            logger.info(f"✓ Loaded {len(df)} records from database")
        else:
            logger.warning("No data found in database")

        return df

    def get_stats(self):
        """Get database statistics"""
        conn = self.connect()
        cursor = conn.cursor()

        cursor.execute("SELECT COUNT(*) FROM banknifty_data")
        total_records = cursor.fetchone()[0]

        cursor.execute("SELECT MIN(date), MAX(date) FROM banknifty_data")
        date_range = cursor.fetchone()

        cursor.execute("SELECT SUM(pnl) FROM banknifty_data WHERE signal IS NOT NULL")
        total_pnl = cursor.fetchone()[0] or 0

        cursor.execute("SELECT COUNT(*) FROM banknifty_data WHERE signal = 'BUY'")
        buy_signals = cursor.fetchone()[0]

        cursor.execute("SELECT COUNT(*) FROM banknifty_data WHERE signal = 'SELL'")
        sell_signals = cursor.fetchone()[0]

        conn.close()

        return {
            'total_records': total_records,
            'date_range': date_range,
            'total_pnl': total_pnl,
            'buy_signals': buy_signals,
            'sell_signals': sell_signals
        }

    def clear_all_data(self):
        """Clear all data from database (use with caution!)"""
        conn = self.connect()
        cursor = conn.cursor()
        cursor.execute("DELETE FROM banknifty_data")
        conn.commit()
        conn.close()
        logger.warning("✓ All data cleared from database")
