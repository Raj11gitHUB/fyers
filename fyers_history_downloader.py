"""
Download historical candle data for ANY Fyers symbol (index, stock, F&O, etc.)

Fyers History API limits 1-min resolution data to 100 days per request,
so this script loops backward in chunks and stitches everything together
into one CSV file per symbol.

Requirements:
    pip install fyers-apiv3 pandas

Setup:
    1. Create an app at https://myapi.fyers.in/ and get client_id + secret
    2. Generate an access_token (via Fyers login flow) and save it to a file
    3. Update s1.ini / Ts.txt (or pass --config / --token paths)

Usage examples:
    # Single symbol, 1-min candles, 5 years back (defaults)
    python fyers_history_downloader.py --symbol NSE:NIFTY50-INDEX

    # A stock, daily candles, 10 years back
    python fyers_history_downloader.py --symbol NSE:RELIANCE-EQ --resolution D --years 10

    # Multiple symbols in one run
    python fyers_history_downloader.py --symbol NSE:RELIANCE-EQ NSE:TCS-EQ NSE:INFY-EQ

    # Multiple symbols from a text file (one symbol per line)
    python fyers_history_downloader.py --symbol-file symbols.txt --resolution 5

    # Custom date range instead of "years back"
    python fyers_history_downloader.py --symbol NSE:NIFTY50-INDEX --from 2023-01-01 --to 2024-01-01
"""

import argparse
import configparser
import os
import time
from datetime import datetime, timedelta

import pandas as pd
from fyers_apiv3 import fyersModel

# ---------------- DEFAULTS (overridable via CLI) ----------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CONFIG_PATH = os.path.join(BASE_DIR, "s1.ini")
DEFAULT_TOKEN_PATH = os.path.join(BASE_DIR, "Ts.txt")
DEFAULT_OUTPUT_DIR = BASE_DIR

# Fyers max days per request, keyed by resolution. Sub-minute/minute-ish
# resolutions are capped at 100 days; daily ("D") can go much further per
# request but we still chunk it to be safe.
CHUNK_DAYS_BY_RESOLUTION = {
    "D": 365 * 3,   # daily candles: chunk in ~3yr blocks
}
DEFAULT_CHUNK_DAYS = 100  # intraday resolutions (1, 2, 3, 5, 10, 15, 30, 60, 120, 240 min)
# ------------------------------------------------------------------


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


def download_symbol(fyers, symbol, resolution, start_date, end_date, chunk_days, sleep_sec):
    """Download all candles for one symbol between start_date and end_date."""
    all_candles = []
    current_to = end_date

    while current_to > start_date:
        current_from = current_to - timedelta(days=chunk_days)
        if current_from < start_date:
            current_from = start_date

        range_from = current_from.strftime("%Y-%m-%d")
        range_to = current_to.strftime("%Y-%m-%d")

        print(f"[{symbol}] Fetching {range_from} -> {range_to} (res={resolution}) ...")
        candles = fetch_chunk(fyers, symbol, resolution, range_from, range_to)
        print(f"  -> Got {len(candles)} candles")

        if candles:
            all_candles.extend(candles)
        elif len(all_candles) > 0:
            print("  -> No data returned, likely reached earliest available date. Stopping.")
            break

        current_to = current_from - timedelta(days=1)
        time.sleep(sleep_sec)

    return all_candles


def candles_to_dataframe(candles):
    # Fyers candle format: [timestamp, open, high, low, close, volume]
    df = pd.DataFrame(candles, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df["datetime"] = pd.to_datetime(df["timestamp"], unit="s") + pd.Timedelta(hours=5, minutes=30)
    df = df.drop_duplicates(subset="timestamp").sort_values("datetime")
    df = df[["datetime", "open", "high", "low", "close", "volume"]]
    return df.reset_index(drop=True)


def safe_filename(symbol, resolution):
    # NSE:RELIANCE-EQ, res 1  -> RELIANCE-EQ_1min.csv
    name = symbol.split(":")[-1]
    res_label = f"{resolution}min" if resolution.isdigit() else resolution
    return f"{name}_{res_label}.csv"


def parse_args():
    p = argparse.ArgumentParser(description="Download historical candle data from Fyers for any symbol(s).")
    p.add_argument("--symbol", nargs="+", default=None,
                    help="One or more Fyers symbols, e.g. NSE:NIFTY50-INDEX NSE:RELIANCE-EQ")
    p.add_argument("--symbol-file", default=None,
                    help="Path to a text file with one symbol per line (used in addition to --symbol)")
    p.add_argument("--resolution", default="1",
                    help="Candle resolution: 1,2,3,5,10,15,30,60,120,240 (minutes) or 'D' for daily. Default: 1")
    p.add_argument("--years", type=float, default=5,
                    help="How many years back to fetch (ignored if --from is given). Default: 5")
    p.add_argument("--from", dest="date_from", default=None,
                    help="Start date YYYY-MM-DD (overrides --years)")
    p.add_argument("--to", dest="date_to", default=None,
                    help="End date YYYY-MM-DD. Default: today")
    p.add_argument("--config", default=DEFAULT_CONFIG_PATH, help="Path to s1.ini style config file")
    p.add_argument("--token", default=DEFAULT_TOKEN_PATH, help="Path to access token file")
    p.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR, help="Directory to save CSV files into")
    p.add_argument("--chunk-days", type=int, default=None,
                    help="Override days-per-request chunk size (default depends on resolution)")
    p.add_argument("--sleep", type=float, default=0.5, help="Seconds to sleep between API calls")
    return p.parse_args()


def prompt_for_inputs(args):
    """If script run with no CLI args (e.g. double-clicked or run in an IDE),
    ask the user interactively instead of failing or silently using defaults."""
    print("=== Fyers Historical Data Downloader ===")
    print("(Just press Enter to accept the default shown in brackets)\n")

    raw = input("Enter symbol(s), comma separated [NSE:SBIN-EQ]: ").strip()
    if raw:
        args.symbol = [s.strip() for s in raw.split(",") if s.strip()]
    else:
        args.symbol = ["NSE:SBIN-EQ"]

    res = input("Enter resolution - 1/5/15/30/60/D for daily [1]: ").strip()
    args.resolution = res if res else "1"

    yrs = input("How many years of history back [5]: ").strip()
    args.years = float(yrs) if yrs else 5

    return args


def resolve_symbols(args):
    symbols = list(args.symbol) if args.symbol else []
    if args.symbol_file:
        if not os.path.isfile(args.symbol_file):
            raise FileNotFoundError(f"Symbol file not found: {args.symbol_file}")
        with open(args.symbol_file, "r") as f:
            file_symbols = [line.strip() for line in f if line.strip() and not line.startswith("#")]
        symbols.extend(file_symbols)

    if not symbols:
        # Fallback default so the script still runs standalone like before
        symbols = ["NSE:NIFTY50-INDEX"]
        print("No --symbol or --symbol-file given, defaulting to NSE:NIFTY50-INDEX")

    # de-dupe, preserve order
    seen = set()
    unique_symbols = []
    for s in symbols:
        if s not in seen:
            seen.add(s)
            unique_symbols.append(s)
    return unique_symbols


def main():
    args = parse_args()

    # If run with no CLI arguments at all (e.g. just "python script.py",
    # double-clicked, or run inside an IDE's Run button), fall back to
    # asking the user interactively instead of erroring out.
    if not args.symbol and not args.symbol_file:
        args = prompt_for_inputs(args)

    symbols = resolve_symbols(args)

    end_date = datetime.strptime(args.date_to, "%Y-%m-%d") if args.date_to else datetime.now()
    if args.date_from:
        start_date = datetime.strptime(args.date_from, "%Y-%m-%d")
    else:
        start_date = end_date - timedelta(days=365 * args.years)

    chunk_days = args.chunk_days or CHUNK_DAYS_BY_RESOLUTION.get(args.resolution, DEFAULT_CHUNK_DAYS)

    os.makedirs(args.output_dir, exist_ok=True)

    client_id, access_token = load_credentials(args.config, args.token)
    fyers = init_fyers(client_id, access_token)

    summary = []
    for symbol in symbols:
        print(f"\n=== {symbol} ===")
        candles = download_symbol(
            fyers, symbol, args.resolution, start_date, end_date, chunk_days, args.sleep
        )

        if not candles:
            print(f"No data downloaded for {symbol}.")
            summary.append((symbol, 0, None, None))
            continue

        df = candles_to_dataframe(candles)
        out_path = os.path.join(args.output_dir, safe_filename(symbol, args.resolution))
        df.to_csv(out_path, index=False)
        print(f"Saved {len(df)} rows to {out_path}")
        print(f"Date range: {df['datetime'].min()} to {df['datetime'].max()}")
        summary.append((symbol, len(df), df["datetime"].min(), df["datetime"].max()))

    print("\n=== Summary ===")
    for symbol, rows, dmin, dmax in summary:
        if rows:
            print(f"{symbol}: {rows} rows, {dmin} -> {dmax}")
        else:
            print(f"{symbol}: FAILED / no data")


if __name__ == "__main__":
    main()
