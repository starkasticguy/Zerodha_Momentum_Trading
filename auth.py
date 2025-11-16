# ============================================================================
# FILE 2: auth.py
# ============================================================================
"""
Handles Zerodha authentication and token management
"""

from kiteconnect import KiteConnect
import json
import os
from datetime import datetime
import config
from logger import get_logger

logger = get_logger(__name__)


class ZerodhaAuth:
    """Manages Zerodha authentication and access tokens"""

    def __init__(self, api_key=None, api_secret=None):
        self.api_key = api_key or config.API_KEY
        self.api_secret = api_secret or config.API_SECRET
        self.kite = KiteConnect(api_key=self.api_key)
        self.token_file = config.TOKEN_FILE

    def get_login_url(self):
        """Generate login URL for manual authentication"""
        login_url = self.kite.login_url()
        logger.info(f"Please login at: {login_url}")
        logger.info("After login, you'll be redirected to a URL.")
        logger.info("Copy the 'request_token' parameter from that URL.")
        return login_url

    def save_access_token(self, request_token):
        """Generate and save access token from request token"""
        try:
            data = self.kite.generate_session(
                request_token=request_token,
                api_secret=self.api_secret
            )

            token_data = {
                'access_token': data['access_token'],
                'created_at': datetime.now().isoformat()
            }

            with open(self.token_file, 'w') as f:
                json.dump(token_data, f, indent=4)

            self.kite.set_access_token(data['access_token'])
            logger.info("✓ Access token saved successfully!")
            return data['access_token']

        except Exception as e:
            logger.error(f"Error saving token: {e}")
            raise

    def load_access_token(self):
        """Load existing access token"""
        try:
            if os.path.exists(self.token_file):
                with open(self.token_file, 'r') as f:
                    token_data = json.load(f)

                self.kite.set_access_token(token_data['access_token'])
                logger.info("✓ Access token loaded successfully!")
                return token_data['access_token']
            else:
                logger.warning("No saved token found. Please login first.")
                return None

        except Exception as e:
            logger.error(f"Error loading token: {e}")
            return None

    def is_token_valid(self):
        """Check if current token is valid"""
        try:
            self.kite.profile()
            return True
        except Exception as e:
            logger.debug(f"Token validation failed: {e}")
            return False

    def get_kite_instance(self):
        """Return authenticated Kite instance"""
        return self.kite

