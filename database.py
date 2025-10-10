# ============================================================================
# FILE 4: database.py
# ============================================================================
"""
SQL database operations for storing and retrieving data
"""

import sqlite3
import pandas as pd
import config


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
                Returns REAL,
                volume INTEGER,
                rsi REAL,
                signal TEXT,
                pnl REAL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        conn.commit()
        conn.close()
        print("✓ Database table ready")

    def save_data(self, df):
        """Save dataframe to SQL database"""
        conn = self.connect()

        try:
            # Use replace to handle duplicates
            df.to_sql('banknifty_data', conn, if_exists='append', index=False)

            # Remove duplicates keeping the latest
            cursor = conn.cursor()
            cursor.execute('''
                DELETE FROM banknifty_data
                WHERE id NOT IN (
                    SELECT MAX(id)
                    FROM banknifty_data
                    GROUP BY date
                )
            ''')

            conn.commit()
            print(f"✓ Saved {len(df)} records to database")
            print(f"  Database: {self.db_name}")

        except Exception as e:
            print(f"Error saving to database: {e}")
        finally:
            conn.close()

    def load_data(self, from_date=None, to_date=None):
        """Load data from SQL database"""
        conn = self.connect()

        query = "SELECT * FROM banknifty_data"
        conditions = []

        if from_date:
            conditions.append(f"date >= '{from_date}'")
        if to_date:
            conditions.append(f"date <= '{to_date}'")

        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        query += " ORDER BY date"

        df = pd.read_sql_query(query, conn)
        conn.close()

        if not df.empty:
            print(f"✓ Loaded {len(df)} records from database")
        else:
            print("No data found in database")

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
        print("✓ All data cleared from database")
