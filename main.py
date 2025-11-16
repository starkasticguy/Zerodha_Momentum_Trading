# ============================================================================
# FILE 6: main.py
# ============================================================================
"""
Main application entry point
Run this file to start the application
"""

from auth import ZerodhaAuth
from data_fetcher import BankNiftyDataFetcher
import config


class ZerodhaBankNiftyApp:
    """Main application orchestrator"""

    def __init__(self, api_key=None, api_secret=None):
        self.auth = ZerodhaAuth(api_key, api_secret)
        self.data_fetcher = None

    def login(self):
        """Handle login flow"""
        # Try to load existing token
        token = self.auth.load_access_token()

        if token and self.auth.is_token_valid():
            print("✓ Using existing valid token")
            self.data_fetcher = BankNiftyDataFetcher(self.auth.get_kite_instance())
            return True

        # Need new login
        print("\n" + "=" * 50)
        print("ZERODHA LOGIN REQUIRED")
        print("=" * 50)

        login_url = self.auth.get_login_url()
        print(f"\n1. Open this URL in browser:\n   {login_url}")
        print("\n2. Login with your Zerodha credentials")
        print("\n3. After redirect, copy the 'request_token' from URL")

        request_token = input("\nEnter request_token: ").strip()

        # Validate request token
        if not request_token:
            print("Error: No request token provided!")
            return False

        if len(request_token) < 20:
            print("Error: Request token appears too short. Please check and try again.")
            return False

        # Alphanumeric validation (Zerodha tokens are alphanumeric)
        if not request_token.replace('_', '').replace('-', '').isalnum():
            print("Error: Request token contains invalid characters.")
            return False

        try:
            self.auth.save_access_token(request_token)
            self.data_fetcher = BankNiftyDataFetcher(self.auth.get_kite_instance())
            return True
        except Exception as e:
            print(f"Error during authentication: {e}")
            return False

    def fetch_and_save_data(self, years=2):
        """Fetch historical data, process it, and save to database"""
        if not self.data_fetcher:
            print("Please login first!")
            return

        print("\n" + "=" * 50)
        print(f"FETCHING BANK NIFTY DATA - LAST {years} YEARS")
        print("=" * 50)

        # Fetch data
        df = self.data_fetcher.fetch_last_n_years(years=years)

        if not df.empty:
            # Process data (add RSI, signals, PnL)
            df, PnL = self.data_fetcher.process_data(df)
            print("PnL is ",PnL)

            # Save to database
            self.data_fetcher.save_to_database(df)

            # Show statistics
            self.data_fetcher.show_stats()
        else:
            print("Failed to fetch data!")

    def view_data(self, from_date=None, to_date=None):
        """View data from database"""
        if not self.data_fetcher:
            print("Please login first!")
            return

        df = self.data_fetcher.load_from_database(from_date, to_date)

        if not df.empty:
            print(f"\nShowing first 5 records:")
            print(df.tail(5).to_string(index=False))
        return df


# =============================================================================
# RUN APPLICATION
# =============================================================================

if __name__ == "__main__":
    import time
    from datetime import datetime, timedelta
    past = time.time()
    print("=" * 50)
    print("BANK NIFTY TRADER - ZERODHA")
    print("=" * 50)

    # Create app instance (uses config.py for credentials)
    app = ZerodhaBankNiftyApp()
    end_date = datetime.now()
    start_date = end_date - timedelta(days= 2*365)
    # Login
    if app.login():
        # Fetch and save data
        app.fetch_and_save_data(years=2)

        # View some data
        df = app.view_data(from_date=start_date, to_date=end_date)

        print(f"\nFinished in {round(time.time()-past, 4)} seconds")

    # Additional operations you can do:
    # app.data_fetcher.show_stats()
    # df = app.data_fetcher.load_from_database()
    # print(df[df['signal'].notna()])  # Show only rows with signals