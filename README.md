# Zerodha Bank Nifty Trading Bot

A secure, well-structured trading bot for Bank Nifty using Zerodha's Kite API with RSI-based strategies and comprehensive backtesting.

## Features

- ✅ **Secure Configuration**: Environment variables for sensitive credentials
- ✅ **SQL Injection Protection**: Parameterized queries throughout
- ✅ **Comprehensive Logging**: Structured logging to file and console
- ✅ **Error Recovery**: Token expiration handling and network error recovery
- ✅ **Input Validation**: Sanitized user inputs
- ✅ **Backtesting Suite**: Multiple trading strategies with detailed reports
- ✅ **OOP Architecture**: Clean, maintainable code structure

## What's Inside

- **Authentication**: Zerodha Kite Connect integration with token management
- **Data Ingestion**: Fetch ~2 years of Bank Nifty historical data (15-minute intervals)
- **Technical Indicators**: RSI, Bollinger Bands, and custom signals
- **SQLite Database**: Efficient storage with UPSERT operations
- **Backtesting**: Using Backtesting.py library
  - RSI Strategy
  - Bollinger Bands Mean Reversion
  - Combined RSI + Bollinger Bands
- **Reports**: Interactive HTML charts with performance metrics

## Installation

1. **Clone the repository**
```bash
git clone <your-repo-url>
cd Zerodha_Momentum_Trading
```

2. **Install dependencies**
```bash
pip install -r requirements.txt
```

Dependencies include:
- `kiteconnect` - Zerodha API client
- `pandas` - Data manipulation
- `backtesting` - Strategy backtesting
- `python-dotenv` - Environment variable management

## Configuration

### Security First! 🔒

**IMPORTANT**: Never commit your actual API credentials to version control.

1. **Copy the example environment file**
```bash
cp .env.example .env
```

2. **Edit `.env` with your actual credentials**
```bash
# Get your API credentials from https://kite.zerodha.com/
ZERODHA_API_KEY=your_actual_api_key
ZERODHA_API_SECRET=your_actual_api_secret
```

3. **Verify `.gitignore` includes**:
   - `.env`
   - `*.json` (token files)
   - `*.db` (database files)
   - `*.log` (log files)

### Configuration Files

- `.env` - Your actual credentials (NOT committed to git)
- `.env.example` - Template showing required variables
- `config.py` - Loads environment variables
- `config.example.py` - Configuration reference

## Usage

### 1. Data Ingestion

Fetch historical data and generate trading signals:

```bash
python3 main.py
```

This will:
1. Authenticate with Zerodha (you'll need to login via browser)
2. Fetch 2 years of Bank Nifty 15-minute data
3. Calculate RSI indicators
4. Generate BUY/SELL signals
5. Save everything to SQLite database

### 2. Run Backtests

After you have data in the database:

```bash
python3 run_backtests.py
```

This generates interactive HTML reports in `./reports/`:
- `rsi_strategy.html` - RSI-based strategy results
- `bollinger_bands_strategy.html` - BB mean reversion results
- `combined_rsi+bb_strategy.html` - Combined strategy results

Each report includes:
- Total Return %
- Sharpe Ratio
- Maximum Drawdown
- Win Rate
- Number of Trades
- Interactive equity curve chart

## Project Structure

```
.
├── main.py              # Main application entry point
├── auth.py              # Zerodha authentication
├── data_fetcher.py      # Historical data fetching
├── database.py          # SQLite operations
├── indicators.py        # Technical indicators & signals
├── logger.py            # Logging configuration
├── run_backtests.py     # Backtesting suite
├── config.py            # Configuration loader
├── .env                 # Your credentials (gitignored)
├── .env.example         # Environment template
├── requirements.txt     # Python dependencies
└── README.md           # This file
```

## Security Improvements

This version includes several security enhancements:

1. **No Hardcoded Credentials**: All sensitive data in environment variables
2. **SQL Injection Prevention**: Parameterized queries only
3. **Input Validation**: Request tokens and user inputs are validated
4. **Token Files Gitignored**: Access tokens never committed
5. **Error Handling**: Specific exception handling, no bare `except` clauses
6. **Logging**: Errors logged securely without exposing credentials

## Database Schema

```sql
CREATE TABLE banknifty_data (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    date TIMESTAMP UNIQUE,
    open REAL,
    high REAL,
    low REAL,
    close REAL,
    returns REAL,
    volume INTEGER,
    rsi REAL,
    signal TEXT,        -- 'BUY', 'SELL', or NULL
    pnl REAL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

## Trading Strategy

### RSI Strategy
- **Buy Signal**: RSI crosses below 20 (oversold)
- **Sell Signal**: RSI crosses above 50 (overbought)
- **Period**: 14 candles

### Bollinger Bands Strategy
- **Buy Signal**: Price touches lower band
- **Sell Signal**: Price touches upper band
- **Period**: 20 candles, 2 standard deviations

### Combined Strategy
- **Buy**: RSI oversold AND price at lower BB
- **Sell**: RSI overbought AND price at upper BB

## Logs

All activity is logged to:
- **Console**: INFO level and above
- **File** (`trading.log`): DEBUG level and above

Log format: `YYYY-MM-DD HH:MM:SS - module - LEVEL - message`

## Troubleshooting

### Token Expired Error
```
TokenException: Token expired or invalid
```
**Solution**: Run `python3 main.py` again and complete the login flow.

### Missing Credentials
```
ValueError: Missing API credentials!
```
**Solution**: Ensure your `.env` file exists and contains valid credentials.

### No Data in Database
```
No data found in database
```
**Solution**: Run `python3 main.py` first to fetch and store data.

## Contributing

1. Never commit sensitive data (tokens, API keys, databases)
2. Follow the existing code structure and OOP patterns
3. Add logging for new features
4. Use parameterized SQL queries
5. Add input validation for user inputs

## Disclaimer

This is for educational purposes only. Trading in financial markets involves risk. Past performance does not guarantee future results. Use at your own risk.

## License

MIT License - See LICENSE file for details
