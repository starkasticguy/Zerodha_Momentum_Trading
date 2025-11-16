# ============================================================================
# FILE 1: config.py
# ============================================================================
"""
Configuration settings for the application
"""
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Zerodha API Credentials
# IMPORTANT: Never commit your actual credentials to version control
# Set these as environment variables or in a .env file
API_KEY = os.getenv("ZERODHA_API_KEY")
API_SECRET = os.getenv("ZERODHA_API_SECRET")

if not API_KEY or not API_SECRET:
    raise ValueError(
        "Missing API credentials! Please set ZERODHA_API_KEY and ZERODHA_API_SECRET "
        "environment variables or create a .env file"
    )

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