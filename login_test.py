"""Step 1: verify Angel credentials.   python login_test.py"""
from common import login

api, resp = login()
print("Login OK")
prof = api.getProfile(resp["data"]["refreshToken"])
print("Name     :", (prof or {}).get("data", {}).get("name"))
print("Exchanges:", (prof or {}).get("data", {}).get("exchanges"))
rms = api.rmsLimit()
print("Available cash:", (rms or {}).get("data", {}).get("availablecash"))
