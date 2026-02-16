import json
import math
import re
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

# Keep it portable: relative path from project root
ART_DIR = Path("D:\\fraud-streaming-pipeline\\artifacts")

MODEL = joblib.load(ART_DIR / "lgbm_model.joblib")
FEATURE_COLS = joblib.load(ART_DIR / "feature_columns.joblib")
FREQ_MAPS = joblib.load(ART_DIR / "freq_maps.joblib")

META = json.loads((ART_DIR / "metadata.json").read_text())
TARGET = META.get("target", "is_fraud")
THRESHOLD = float(META.get("threshold_f2", 0.5))
SANITIZE_RE = re.compile(META.get("sanitize_regex", r"[^0-9a-zA-Z_]+"))

def sanitize_token(x) -> str:
    s = "" if x is None else str(x)
    s = SANITIZE_RE.sub("_", s)
    s = re.sub(r"_+", "_", s).strip("_")
    return s

def haversine_km(lat1, lon1, lat2, lon2) -> float:
    try:
        lat1, lon1, lat2, lon2 = map(float, [lat1, lon1, lat2, lon2])
    except Exception:
        return 0.0
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return float(2 * R * math.asin(math.sqrt(a)))

def build_features(event: dict) -> pd.DataFrame:
    # 1) Start with a fully-zero row with ALL expected columns (fast, no fragmentation)
    X = pd.DataFrame(0.0, index=[0], columns=FEATURE_COLS)

    def set_if_present(col: str, val) -> None:
        if col in X.columns:
            X.at[0, col] = val

    # 2) Engineered datetime features
    trans_time = event.get("trans_date_trans_time")
    t = pd.to_datetime(trans_time, errors="coerce")

    set_if_present("trans_hour", 0 if pd.isna(t) else int(t.hour))
    set_if_present("trans_dayofweek", 0 if pd.isna(t) else int(t.dayofweek))
    set_if_present("trans_month", 0 if pd.isna(t) else int(t.month))
    set_if_present("trans_day", 0 if pd.isna(t) else int(t.day))

    # 3) Amount + log_amt
    amt_raw = event.get("amt", 0.0)
    amt = pd.to_numeric(amt_raw, errors="coerce")
    amt = 0.0 if pd.isna(amt) else float(amt)
    set_if_present("amt", amt)
    set_if_present("log_amt", float(np.log1p(amt)))

    # 4) Age
    dob_raw = event.get("dob")
    dob = pd.to_datetime(dob_raw, errors="coerce")
    if (not pd.isna(dob)) and (not pd.isna(t)):
        age = max(0.0, min(120.0, (t - dob).days / 365.25))
    else:
        age = 0.0
    set_if_present("age", float(age))

    # 5) Distance customer <-> merchant
    km = haversine_km(event.get("lat"), event.get("long"), event.get("merch_lat"), event.get("merch_long"))
    set_if_present("cust_merchant_km", float(km))

    # 6) Numeric passthroughs (only if they are part of FEATURE_COLS)
    for base in ["lat", "long", "city_pop", "merch_lat", "merch_long"]:
        v = pd.to_numeric(event.get(base, 0.0), errors="coerce")
        v = 0.0 if pd.isna(v) else float(v)
        set_if_present(base, v)

    # 7) Frequency encoding for high-card columns (cc_num/city/job/zip)
    for col, fmap in FREQ_MAPS.items():
        raw = str(event.get(col, ""))
        freq = float(fmap.get(raw, 0.0))
        set_if_present(col + "_freq", freq)

    # 8) One-hot for low-card columns (merchant/category/gender/state)
    merchant = sanitize_token(event.get("merchant", ""))
    category = sanitize_token(event.get("category", ""))
    gender = sanitize_token(event.get("gender", ""))
    state = sanitize_token(event.get("state", ""))

    for prefix, token in [("merchant_", merchant), ("category_", category), ("gender_", gender), ("state_", state)]:
        if token:
            col = prefix + token
            if col in X.columns:
                X.at[0, col] = 1.0

    # 9) Ensure numeric dtype (LightGBM expects numeric matrix)
    X = X.apply(pd.to_numeric, errors="coerce").fillna(0.0)

    return X

def score_event(event: dict) -> tuple[float, int]:
    # drop target if present (doesn't hurt if absent)
    if TARGET in event:
        event = dict(event)
        event.pop(TARGET, None)

    X = build_features(event)
    proba = float(MODEL.predict_proba(X)[0, 1])
    pred = 1 if proba >= THRESHOLD else 0
    return proba, pred
