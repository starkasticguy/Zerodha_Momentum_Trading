# ============================================================================
# FILE 1: config.py
# ============================================================================
"""
Configuration settings for the application
"""

# Zerodha API Credentials
API_KEY = "pi2xk2iokf0u2nt3"
API_SECRET = "ssifv93g7g6xo9lofpduwwzy4n45q3d2"

# Database Configuration
DATABASE_NAME = "banknifty_data.db"

# Token Storage
TOKEN_FILE = "zerodha_token.json"

# Bank Nifty Configuration
INSTRUMENT_TOKEN = "260105"  # Bank Nifty
DATA_INTERVAL = "15minute"

# RSI Settings
RSI_PERIOD = 14
RSI_OVERSOLD = 20
RSI_OVERBOUGHT = 50

# Data Fetching
CHUNK_DAYS = 60  # Zerodha's limit per request