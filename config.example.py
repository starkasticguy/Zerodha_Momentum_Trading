# ============================================================================
# FILE: config.example.py
# ============================================================================
"""
Configuration settings template for the application
Copy this file to config.py and fill in your actual credentials
"""
import os

# Zerodha API Credentials
# Get these from https://kite.zerodha.com/
API_KEY = os.getenv("ZERODHA_API_KEY", "your_api_key_here")
API_SECRET = os.getenv("ZERODHA_API_SECRET", "your_api_secret_here")

# Database Configuration
DATABASE_NAME = os.getenv("DATABASE_NAME", "banknifty_data.db")

# Token Storage
TOKEN_FILE = os.getenv("TOKEN_FILE", "zerodha_token.json")

# Bank Nifty Configuration
INSTRUMENT_TOKEN = os.getenv("INSTRUMENT_TOKEN", "260105")  # Bank Nifty
DATA_INTERVAL = os.getenv("DATA_INTERVAL", "15minute")

# RSI Settings
RSI_PERIOD = int(os.getenv("RSI_PERIOD", "14"))
RSI_OVERSOLD = int(os.getenv("RSI_OVERSOLD", "20"))
RSI_OVERBOUGHT = int(os.getenv("RSI_OVERBOUGHT", "50"))

# Data Fetching
CHUNK_DAYS = int(os.getenv("CHUNK_DAYS", "60"))  # Zerodha's limit per request

# Logging Configuration
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOG_FILE = os.getenv("LOG_FILE", "trading.log")
