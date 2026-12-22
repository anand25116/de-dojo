"""Paths and tunables. Everything lives under DOJO_HOME (default: ./data)."""

import os
from pathlib import Path


def home() -> Path:
    return Path(os.environ.get("DOJO_HOME", "data")).resolve()


def landing() -> Path:
    return home() / "landing"


def warehouse_path() -> Path:
    return home() / "warehouse.db"


# Late data: when building facts, re-check orders whose events are this many days old.
LOOKBACK_DAYS = int(os.environ.get("DOJO_LOOKBACK_DAYS", "3"))

# Fixed FX rates for the toy example (a real pipeline would load a rates table daily).
FX_TO_USD = {"USD": 1.0, "EUR": 1.10, "GBP": 1.27}

# Data quality thresholds
MAX_QUARANTINE_RATE = float(os.environ.get("DOJO_MAX_QUARANTINE_RATE", "0.05"))
MAX_UNKNOWN_CUSTOMER_RATE = float(os.environ.get("DOJO_MAX_UNKNOWN_CUSTOMER_RATE", "0.08"))
VOLUME_TOLERANCE = float(os.environ.get("DOJO_VOLUME_TOLERANCE", "0.5"))

# Salt for hashing emails in the shared view
MASKING_SALT = os.environ.get("DOJO_MASKING_SALT", "change-me")
