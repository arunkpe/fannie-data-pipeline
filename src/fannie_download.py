"""
Fannie Mae SF Loan Performance -- raw download only.

Auth/endpoint code is the same as fannie_lps_pipeline.ipynb (PD) and the LGD notebook.
Downloads one zip per acquisition quarter to RAW_DIR. No parse, no aggregation.

Flow (two-hop):
  1. PingOne OAuth2 client_credentials -> access token (cached, refresh 60s before expiry)
  2. GET /v1/sf-loan-performance-data/years/{y}/quarters/{q}  (header: x-public-access-token)
     -> JSON {"lphResponse": [{"s3Uri": ...}, ...]}
  3. GET each signed S3 URI (NO auth header) -> zip with one pipe-delimited, headerless CSV (the downstream reader validates its field count)
"""
import argparse
import time
import base64
import zipfile
import requests
import os
from pathlib import Path

# ---------------- Config ----------------
BASE_DIR = Path(os.environ.get("FANNIE_DATA_ROOT", "/data/fannie"))
RAW_DIR = BASE_DIR / "raw"

API_BASE = "https://api.fanniemae.com"
API_PATH_TEMPLATE = "/v1/sf-loan-performance-data/years/{year}/quarters/{quarter}"
TOKEN_URL = os.environ.get("FANNIE_TOKEN_URL", "https://auth.pingone.com/4c2b23f9-52b1-4f8f-aa1f-1d477590770c/as/token")

# Resolve secrets only when authenticating, so importing and offline tests are safe.
# Never print credentials or signed S3 URLs.

YEARS = list(range(2004, 2025))
QUARTERS = ["Q1", "Q2", "Q3", "Q4"]

# ---------------- Auth ----------------
_token_cache = {"token": None, "expires_at": 0}

def get_auth_headers():
    """Return headers with a valid token. Refreshes ~1 min before expiry."""
    now = time.time()
    if _token_cache["token"] and now < _token_cache["expires_at"] - 60:
        return {"x-public-access-token": _token_cache["token"]}

    client_id = os.environ.get("FANNIE_CLIENT_ID")
    client_secret = os.environ.get("FANNIE_CLIENT_SECRET")
    if not client_id or not client_secret:
        raise RuntimeError("Set FANNIE_CLIENT_ID and FANNIE_CLIENT_SECRET in your environment")
    b64 = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
    resp = requests.post(
        TOKEN_URL,
        headers={"Authorization": f"Basic {b64}",
                 "Content-Type": "application/x-www-form-urlencoded"},
        data={"grant_type": "client_credentials"},
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    _token_cache["token"] = data["access_token"]
    _token_cache["expires_at"] = now + data.get("expires_in", 3600)
    return {"x-public-access-token": _token_cache["token"]}


def get_signed_urls(year, quarter):
    """Quarterly endpoint -> list of signed S3 URIs. [] if quarter not published (404)."""
    url = API_BASE + API_PATH_TEMPLATE.format(year=year, quarter=quarter)
    headers = {**get_auth_headers(), "Content-Type": "application/json"}
    resp = requests.get(url, headers=headers, timeout=60)
    if resp.status_code == 404:
        return []
    resp.raise_for_status()
    items = resp.json().get("lphResponse", []) or []
    return [item["s3Uri"] for item in items if item.get("s3Uri")]

# ---------------- Download ----------------
def _zip_ok(path):
    """True if the zip opens and passes CRC check. Catches truncated downloads."""
    try:
        with zipfile.ZipFile(path) as zf:
            return zf.testzip() is None
    except zipfile.BadZipFile:
        return False


def download_quarter(year, quarter, max_retries=3, overwrite=False):
    """
    Download all files for one acquisition quarter to RAW_DIR.
    Returns list of local zip paths.

    CALLOUTS:
      - Signed S3 URIs expire after ~1 hour. On retry we fetch NEW URIs, not reuse old ones.
      - Write to .part, rename only after the zip validates. A killed run never leaves
        a half-file that looks complete.
      - Existing valid zips are skipped unless overwrite=True. Safe to re-run the loop.
    """
    if quarter not in QUARTERS:
        raise ValueError("Quarter must be Q1, Q2, Q3, or Q4")
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out_paths = []
    for attempt in range(1, max_retries + 1):
        try:
            uris = get_signed_urls(year, quarter)
            if not uris:
                print(f"{year}{quarter}: no files published (404/empty)")
                return []
            out_paths = []
            for i, uri in enumerate(uris):
                suffix = f"_{i}" if len(uris) > 1 else ""
                dest = RAW_DIR / f"{year}{quarter}{suffix}.zip"
                out_paths.append(dest)
                if dest.exists() and not overwrite and _zip_ok(dest):
                    print(f"{dest.name}: exists, skip")
                    continue
                part = dest.with_suffix(".zip.part")
                t0 = time.time()
                # No auth header on S3 -- the signature is in the query string.
                with requests.get(uri, stream=True, timeout=600) as r:
                    r.raise_for_status()
                    with open(part, "wb") as f:
                        for chunk in r.iter_content(chunk_size=1024 * 1024):
                            f.write(chunk)
                if not _zip_ok(part):
                    part.unlink(missing_ok=True)
                    raise IOError(f"{dest.name}: corrupt/truncated zip")
                part.replace(dest)
                mb = dest.stat().st_size / 1e6
                print(f"{dest.name}: {mb:,.0f} MB in {time.time() - t0:,.0f}s")
            return out_paths
        except Exception as e:
            print(f"{year}{quarter}: attempt {attempt}/{max_retries} failed ({type(e).__name__})")
            if attempt == max_retries:
                # HTTP errors can embed expiring credential-bearing URLs. Do not expose them.
                raise RuntimeError(f"{year}{quarter}: download failed ({type(e).__name__})") from None
            time.sleep(10 * attempt)
    return out_paths


def download_all(years=YEARS, quarters=QUARTERS):
    """Loop all quarters. Logs failures and keeps going."""
    failed = []
    for y in years:
        for q in quarters:
            try:
                download_quarter(y, q)
            except Exception as e:
                failed.append((y, q, str(e)))
    if failed:
        print("\nFAILED:")
        for y, q, e in failed:
            print(f"  {y}{q}: {e}")
    else:
        print("\nAll quarters downloaded.")
    return failed


def main():
    parser = argparse.ArgumentParser(description="Download authorized Fannie Mae quarter ZIPs only")
    parser.add_argument("--years", type=int, nargs="+", required=True)
    parser.add_argument("--quarters", nargs="+", choices=QUARTERS, default=QUARTERS)
    parser.add_argument("--raw-dir", type=Path, required=True)
    args = parser.parse_args()
    if any(year < 1900 or year > 2200 for year in args.years):
        parser.error("Invalid year")
    global RAW_DIR
    RAW_DIR = args.raw_dir.expanduser().resolve()
    failures = download_all(years=args.years, quarters=args.quarters)
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
