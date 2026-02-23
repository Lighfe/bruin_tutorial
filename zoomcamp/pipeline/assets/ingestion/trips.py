"""@bruin

type: python

image: python:3.11
connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: vendor_id
    type: integer
    description: "Vendor ID (1=Creative Mobile, 2=VeriFone)"
  - name: pickup_datetime
    type: timestamp
    description: "Trip pickup timestamp"
  - name: dropoff_datetime
    type: timestamp
    description: "Trip dropoff timestamp"
  - name: passenger_count
    type: integer
    description: "Number of passengers"
  - name: trip_distance
    type: float
    description: "Trip distance in miles"
  - name: ratecode_id
    type: integer
    description: "Rate code ID"
  - name: store_and_fwd_flag
    type: string
    description: "Store and forward flag (Y/N)"
  - name: pickup_location_id
    type: integer
    description: "TLC location ID for pickup"
  - name: dropoff_location_id
    type: integer
    description: "TLC location ID for dropoff"
  - name: payment_type
    type: integer
    description: "Payment type code (see ingestion.payment_lookup)"
  - name: fare_amount
    type: float
    description: "Fare amount in dollars"
  - name: extra
    type: float
    description: "Miscellaneous extra charges"
  - name: mta_tax
    type: float
    description: "MTA tax amount"
  - name: tip_amount
    type: float
    description: "Tip amount in dollars"
  - name: tolls_amount
    type: float
    description: "Tolls amount in dollars"
  - name: total_amount
    type: float
    description: "Total amount charged"
  - name: taxi_type
    type: string
    description: "Taxi type (yellow, green, etc.)"
  - name: extracted_at
    type: timestamp
    description: "When this row was extracted by the ingestion job"

@bruin"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Iterable, List

import pandas as pd
import requests
from dateutil import parser as dateparser
from dateutil.relativedelta import relativedelta


logging.basicConfig(level=logging.INFO)
LOG = logging.getLogger(__name__)


BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/"


def _parse_vars() -> List[str]:
  # Try BRUIN_VARS (JSON) first, then environment taxi_types, then default to ['yellow']
  bv = os.environ.get("BRUIN_VARS")
  if bv:
    try:
      parsed = json.loads(bv)
      taxi_types = parsed.get("taxi_types") or parsed.get("taxiType")
      if taxi_types:
        return list(taxi_types)
    except Exception:
      LOG.debug("BRUIN_VARS present but not JSON or missing taxi_types")

  env_tt = os.environ.get("taxi_types") or os.environ.get("BRUIN_TAXI_TYPES")
  if env_tt:
    try:
      return json.loads(env_tt)
    except Exception:
      return [t.strip() for t in env_tt.split(",") if t.strip()]

  return ["yellow"]


def _parse_date(s: str | None, default: datetime) -> datetime:
  if not s:
    return default
  return dateparser.parse(s)


def _iter_month_starts(start: datetime, end: datetime) -> Iterable[datetime]:
  cur = datetime(start.year, start.month, 1)
  last = datetime(end.year, end.month, 1)
  while cur <= last:
    yield cur
    cur = cur + relativedelta(months=1)


def _remote_file_exists(url: str, timeout: int = 10) -> bool:
  try:
    r = requests.head(url, timeout=timeout)
    return r.status_code == 200
  except Exception:
    return False


def _download(url: str, dest: Path, timeout: int = 60) -> None:
  dest.parent.mkdir(parents=True, exist_ok=True)
  LOG.info("Downloading %s -> %s", url, dest)
  with requests.get(url, stream=True, timeout=timeout) as r:
    r.raise_for_status()
    with open(dest, "wb") as fh:
      for chunk in r.iter_content(chunk_size=8192):
        if chunk:
          fh.write(chunk)


def materialize():
  """Download source parquet files for the run window and return a concatenated DataFrame.

  Uses environment variables documented in the tutorial:
  - BRUIN_START_DATE (YYYY-MM-DD)
  - BRUIN_END_DATE (YYYY-MM-DD)
  - BRUIN_VARS (JSON) or taxi_types env var

  The function returns a pandas.DataFrame which the Bruin Python materializer can write
  into the configured connection using the declared `materialization` in the header.
  """
  # read date window
  today = datetime.utcnow()
  start = _parse_date(os.environ.get("BRUIN_START_DATE"), today - relativedelta(months=1))
  end = _parse_date(os.environ.get("BRUIN_END_DATE"), today)

  taxi_types = _parse_vars()
  LOG.info("Run window: %s -> %s, taxi_types=%s", start.date(), end.date(), taxi_types)

  downloaded: List[Path] = []
  dfs: List[pd.DataFrame] = []
  out_dir = Path("ingestion_data")

  for taxi in taxi_types:
    for m in _iter_month_starts(start, end):
      name = f"{taxi}_tripdata_{m.year}-{m.month:02d}.parquet"
      url = BASE_URL + name
      if not _remote_file_exists(url):
        LOG.info("Source not found, skipping: %s", url)
        continue

      dest = out_dir / taxi / name
      try:
        _download(url, dest)
      except Exception as exc:
        LOG.warning("Failed to download %s: %s", url, exc)
        continue

      downloaded.append(dest)

      try:
        df = pd.read_parquet(dest)
        # Normalize column names from TLC source to our schema
        # First convert all column names to lowercase for consistent mapping
        df.columns = df.columns.str.lower()
        
        col_mapping = {
          "tpep_pickup_datetime": "pickup_datetime",
          "tpep_dropoff_datetime": "dropoff_datetime",
          "pulocationid": "pickup_location_id",
          "dolocationid": "dropoff_location_id",
          "vendorid": "vendor_id",
          "ratecodeid": "ratecode_id",
        }
        df = df.rename(columns=col_mapping)
        df["taxi_type"] = taxi
        df["extracted_at"] = datetime.utcnow()
        dfs.append(df)
        LOG.info("Read %s rows from %s with columns: %s", len(df), dest, list(df.columns)[:5])
      except Exception as exc:
        LOG.warning("Failed to read parquet %s: %s", dest, exc)

  if not dfs:
    LOG.warning("No data downloaded for the requested window. Returning empty DataFrame.")
    return pd.DataFrame()

  final = pd.concat(dfs, ignore_index=True, copy=False)
  LOG.info("Concatenated dataframe rows=%s columns=%s", final.shape[0], final.shape[1])

  # Persist a small manifest for downstream debugging
  manifest = out_dir / "downloaded_files.txt"
  manifest.parent.mkdir(parents=True, exist_ok=True)
  with open(manifest, "w") as fh:
    for p in downloaded:
      fh.write(str(p) + "\n")

  return final


if __name__ == "__main__":
  df = materialize()
  print(f"Downloaded rows: {len(df)}")


