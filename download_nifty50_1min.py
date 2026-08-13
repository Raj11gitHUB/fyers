"""
Download NIFTY 50 Index 1-minute historical candle data from Fyers API.

Fyers History API limits 1-min resolution data to 100 days per request,
so this script loops backward in 100-day chunks and stitches everything
together into one CSV file.

Requirements:
    pip install fyers-apiv3 pandas

Setup:
    1. Create an app at https://myapi.fyers.in/ and get client_id + secret
    2. Generate an access_token (via Fyers login flow) and save it to a file
    3. Update CONFIG section below
"""

import configparser
import os
import time
from datetime import datetime, timedelta

import pandas as pd
from fyers_apiv3 import fyersModel

# ---------------- CONFIG ----------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "s1.ini")   # same as your option chain script
TOKEN_PATH = os.path.join(BASE_DIR, "Ts.txt")    # same as your option chain script
SYMBOL = "NSE:NIFTY50-INDEX"
RESOLUTION = "1"                # 1-minute candles
CHUNK_DAYS = 100                 # Fyers max per request for 1-min resolution
YEARS_BACK = 5                   # how far back to try (adjust as needed)
OUTPUT_CSV = os.path.join(BASE_DIR, "nifty50_1min_history.csv")
# -----------------------------------------


def load_credentials(config_path, token_path):
    if not os.path.isfile(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")
    if not os.path.isfile(token_path):
        raise FileNotFoundError(f"Token file not found: {token_path}")

    config = configparser.ConfigParser()
    read_files = config.read(config_path)
    if not read_files:
        raise RuntimeError(f"Could not read config file (empty or bad encoding): {config_path}")
    if "fyers" not in config:
        raise KeyError(
            f"'[fyers]' section not found in {config_path}. "
            f"Sections found: {config.sections()}"
        )

    client_id = config["fyers"]["client_id"]
    with open(token_path, "r") as f:
        access_token = f.read().strip()
    return client_id, access_token


def init_fyers(client_id, access_token):
    return fyersModel.FyersModel(
        client_id=client_id,
        token=access_token,
        is_async=False,
        log_path=""
    )


def fetch_chunk(fyers, symbol, resolution, range_from, range_to):
    """Fetch one chunk of historical candles. Dates as 'YYYY-MM-DD' strings."""
    data = {
        "symbol": symbol,
        "resolution": resolution,
        "date_format": "1",       # 1 = yyyy-mm-dd strings
        "range_from": range_from,
        "range_to": range_to,
        "cont_flag": "1"
    }
    response = fyers.history(data=data)
    if response.get("s") != "ok":
        print(f"  -> Failed [{range_from} to {range_to}]: {response}")
        return []
    return response.get("candles", [])


def download_all(fyers, symbol, resolution, years_back, chunk_days):
    all_candles = []
    end_date = datetime.now()
    start_boundary = end_date - timedelta(days=365 * years_back)

    current_to = end_date
    while current_to > start_boundary:
        current_from = current_to - timedelta(days=chunk_days)
        if current_from < start_boundary:
            current_from = start_boundary

        range_from = current_from.strftime("%Y-%m-%d")
        range_to = current_to.strftime("%Y-%m-%d")

        print(f"Fetching {range_from} -> {range_to} ...")
        candles = fetch_chunk(fyers, symbol, resolution, range_from, range_to)
        print(f"  -> Got {len(candles)} candles")

        if candles:
            all_candles.extend(candles)
        elif len(all_candles) > 0:
            # No data returned and we already have some -> likely hit the
            # earliest available date, stop early.
            print("  -> No data returned, likely reached earliest available date. Stopping.")
            break

        current_to = current_from - timedelta(days=1)
        time.sleep(0.5)  # be gentle on rate limits

    return all_candles


def candles_to_dataframe(candles):
    # Fyers candle format: [timestamp, open, high, low, close, volume]
    df = pd.DataFrame(candles, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["datetime"] = pd.to_datetime(df["timestamp"], unit="s") + pd.Timedelta(hours=5, minutes=30)
    df = df.drop_duplicates(subset="timestamp").sort_values("datetime")
    df = df[["datetime", "open", "high", "low", "close", "volume"]]
    return df.reset_index(drop=True)


if __name__ == "__main__":
    client_id, access_token = load_credentials(CONFIG_PATH, TOKEN_PATH)
    fyers = init_fyers(client_id, access_token)

    candles = download_all(fyers, SYMBOL, RESOLUTION, YEARS_BACK, CHUNK_DAYS)

    if not candles:
        print("No data downloaded.")
    else:
        df = candles_to_dataframe(candles)
        df.to_csv(OUTPUT_CSV, index=False)
        print(f"\nSaved {len(df)} rows to {OUTPUT_CSV}")
        print(f"Date range: {df['datetime'].min()} to {df['datetime'].max()}")
