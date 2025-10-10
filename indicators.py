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
        Calculate PnL for each trade

        Args:
            df: DataFrame with 'signal' and 'close' columns

        Returns:
            List of PnL values
        """
        pnl_list = []
        position = None
        entry_price = 0

        for i in range(len(df)):
            signal = df['signal'].iloc[i]
            current_price = df['close'].iloc[i]

            if signal == 'BUY' and position is None:
                position = 'LONG'
                entry_price = current_price
                pnl_list.append(0)

            elif signal == 'SELL' and position == 'LONG':
                returns = df["Returns"].iloc[i]
                pnl_list.append(returns)
                position = None
                entry_price = 0

            else:
                # Hold position or no position
                if position == 'LONG':
                    returns = df["Returns"].iloc[i]
                    pnl_list.append(returns)
                else:
                    pnl_list.append(0)

        return pnl_list
