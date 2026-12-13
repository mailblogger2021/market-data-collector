"""Shared Angel One login + instrument master helpers."""
import os, sys
import pyotp, requests, pandas as pd
from dotenv import load_dotenv
from SmartApi import SmartConnect
import logging, logzero
logzero.loglevel(logging.CRITICAL)  # the library logs the full login request (incl. PIN) on errors

ROOT = os.path.dirname(os.path.abspath(__file__))
MASTER_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
DATA_DIR = os.path.join(ROOT, "data")
os.makedirs(DATA_DIR, exist_ok=True)


def login():
    load_dotenv(os.path.join(ROOT, ".env"))
    keys = ["ANGEL_API_KEY", "ANGEL_CLIENT_CODE", "ANGEL_PIN", "ANGEL_TOTP_SECRET"]
    missing = [k for k in keys if not os.getenv(k)]
    if missing:
        sys.exit(f"Missing in .env: {missing}")
    api = SmartConnect(api_key=os.getenv("ANGEL_API_KEY"))
    totp = pyotp.TOTP(os.getenv("ANGEL_TOTP_SECRET").replace(" ", "")).now()
    resp = api.generateSession(os.getenv("ANGEL_CLIENT_CODE"), os.getenv("ANGEL_PIN"), totp)
    if not resp or not resp.get("status"):
        msg = (resp or {}).get("message", "no response")
        sys.exit(f"Login failed: {msg} (check ANGEL_PIN = 4 digits only, TOTP secret, API key)")
    return api, resp


def load_master(refresh=False):
    """Angel instrument master (tokens, lot sizes, expiries, strikes). Cached ~20 h."""
    path = os.path.join(DATA_DIR, "instrument_master.parquet")
    if os.path.exists(path) and not refresh:
        age_h = (pd.Timestamp.now().timestamp() - os.path.getmtime(path)) / 3600
        if age_h < 20:
            return pd.read_parquet(path)
    print("Downloading instrument master...")
    df = pd.DataFrame(requests.get(MASTER_URL, timeout=120).json())
    df["strike"] = pd.to_numeric(df["strike"], errors="coerce") / 100   # master stores strike x 100
    df["lotsize"] = pd.to_numeric(df["lotsize"], errors="coerce")
    df["expiry_dt"] = pd.to_datetime(df["expiry"], format="%d%b%Y", errors="coerce")
    df.to_parquet(path, index=False)
    return df
