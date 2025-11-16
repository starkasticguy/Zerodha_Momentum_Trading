# ============================================================================
# FILE 3: indicators.py
# ============================================================================
"""
Technical indicators and trading signal generation
"""

import pandas as pd
import config


class TechnicalIndicators:
    """Calculates technical indicators and generates trading signals"""

    @staticmethod
    def calculate_rsi(df, period=None):
        """
        Calculate RSI (Relative Strength Index)

        Args:
            df: DataFrame with 'close' column
            period: RSI period (default from config)

        Returns:
            Series with RSI values
        """
        period = period or config.RSI_PERIOD

        delta = df['close'].diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=period).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=period).mean()

        rs = gain / loss
        rsi = 100 - (100 / (1 + rs))
        return rsi

    @staticmethod
    def calculate_returns(df):
        """

        :param df:
        :return:
        """
        df["returns"] = df["close"].pct_change()
        return df["returns"]
    @staticmethod
    def generate_signals(df, rsi_oversold=None, rsi_overbought=None):
        """
        Generate BUY/SELL signals based on RSI

        Args:
            df: DataFrame with 'rsi' column
            rsi_oversold: Oversold threshold (default from config)
            rsi_overbought: Overbought threshold (default from config)

        Returns:
            List of signals (BUY/SELL/None)
        """
        rsi_oversold = rsi_oversold or config.RSI_OVERSOLD
        rsi_overbought = rsi_overbought or config.RSI_OVERBOUGHT

        signals = []

        for i in range(len(df)):
            if i == 0 or pd.isna(df['rsi'].iloc[i]):
                signals.append(None)
            elif df['rsi'].iloc[i] <= rsi_oversold and df['rsi'].iloc[i-1] >= rsi_oversold:
                signals.append('BUY')
            elif df['rsi'].iloc[i] >= rsi_overbought and df['rsi'].iloc[i-1] <= rsi_overbought:
                signals.append('SELL')
            else:
                signals.append(None)

        return signals

    @staticmethod
    def calculate_pnl(df):
        """
        Calculate PnL (percentage returns) for each period based on position

        Logic:
        - When BUY signal: Enter LONG position, pnl = 0 for that candle
        - While in LONG: Accumulate returns for each candle
        - When SELL signal: Exit position, include final return
        - When no position: pnl = 0

        Args:
            df: DataFrame with 'signal', 'returns', and 'close' columns

        Returns:
            List of PnL values (percentage returns when in position, 0 otherwise)
        """
        pnl_list = []
        position = None

        for i in range(len(df)):
            signal = df['signal'].iloc[i]

            # Get returns for current period (will be NaN for first row)
            current_returns = df["returns"].iloc[i] if not pd.isna(df["returns"].iloc[i]) else 0

            if signal == 'BUY' and position is None:
                # Enter LONG position
                position = 'LONG'
                pnl_list.append(0)  # No PnL on entry

            elif signal == 'SELL' and position == 'LONG':
                # Exit LONG position - include the return for this period
                pnl_list.append(current_returns)
                position = None

            else:
                # Hold position or no position
                if position == 'LONG':
                    # In position - accumulate returns
                    pnl_list.append(current_returns)
                else:
                    # No position - no PnL
                    pnl_list.append(0)

        return pnl_list
