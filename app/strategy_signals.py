"""Pure technical indicators, signal evaluation, option momentum, and tier sizing.

Kept free of file I/O, broker state, and eager pandas/numpy imports so CLI paths
like `flatten --scheduled` and `eod-alerts` remain fast and lightweight.
"""

from __future__ import annotations

from typing import Callable, Dict, Optional, Tuple


def _pd():
    import pandas as pd_mod
    return pd_mod


def _np():
    import numpy as np_mod
    return np_mod


def compute_supertrend(df, period: int = 10, multiplier: float = 2.0, *, tr=None) -> Tuple:
    """
    Compute Supertrend (period=10, multiplier=2.0) for fast 3-minute scalping.
    Returns (supertrend_line, supertrend_dir) where dir is +1 (Bullish/Green) or -1 (Bearish/Red).
    """
    pd_mod = _pd()
    np_mod = _np()
    hl2 = (df["high"] + df["low"]) / 2.0
    if tr is None:
        prev_close = df["close"].shift(1)
        high_low = df["high"] - df["low"]
        high_close = (df["high"] - prev_close).abs()
        low_close = (df["low"] - prev_close).abs()
        tr = np_mod.maximum(high_low, np_mod.maximum(high_close.fillna(0.0), low_close.fillna(0.0)))
    atr = tr.ewm(alpha=1.0 / period, adjust=False).mean().bfill()

    upperband = (hl2 + multiplier * atr).values.copy()
    lowerband = (hl2 - multiplier * atr).values.copy()
    close = df["close"].values
    n = len(df)
    st_dir = np_mod.ones(n, dtype=int)
    st_line = np_mod.zeros(n, dtype=float)
    st_line[0] = lowerband[0]

    for i in range(1, n):
        if close[i - 1] > lowerband[i - 1]:
            lowerband[i] = max(lowerband[i], lowerband[i - 1])
        if close[i - 1] < upperband[i - 1]:
            upperband[i] = min(upperband[i], upperband[i - 1])

        if close[i] > upperband[i - 1]:
            st_dir[i] = 1
        elif close[i] < lowerband[i - 1]:
            st_dir[i] = -1
        else:
            st_dir[i] = st_dir[i - 1]
            if st_dir[i] == 1 and lowerband[i] < lowerband[i - 1]:
                lowerband[i] = lowerband[i - 1]
            if st_dir[i] == -1 and upperband[i] > upperband[i - 1]:
                upperband[i] = upperband[i - 1]

        st_line[i] = lowerband[i] if st_dir[i] == 1 else upperband[i]

    return pd_mod.Series(st_line, index=df.index), pd_mod.Series(st_dir, index=df.index)


def compute_indicators(df):
    if df.empty or len(df) < 25:
        return df
    pd_mod = _pd()
    np_mod = _np()
    df = df.copy()
    df["ema9"] = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21, adjust=False).mean()

    # MACD (12, 26, 9) + Histogram
    ema12 = df["close"].ewm(span=12, adjust=False).mean()
    ema26 = df["close"].ewm(span=26, adjust=False).mean()
    df["macd"] = ema12 - ema26
    df["macd_sig"] = df["macd"].ewm(span=9, adjust=False).mean()
    df["macd_hist"] = df["macd"] - df["macd_sig"]

    # Intraday VWAP (reset per day)
    df["date"] = df.index.date
    df["typ_vol"] = ((df["high"] + df["low"] + df["close"]) / 3.0) * df["volume"]
    df["cum_vol"] = df.groupby("date")["volume"].cumsum().replace(0, np_mod.nan)
    df["cum_typ_vol"] = df.groupby("date")["typ_vol"].cumsum()
    df["vwap"] = df["cum_typ_vol"] / df["cum_vol"]
    df["vwap"] = df["vwap"].fillna(df["close"])

    # RSI (14)
    delta = df["close"].diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    rs = gain / loss.replace(0, np_mod.nan)
    df["rsi"] = 100.0 - (100.0 / (1.0 + rs))
    df["rsi"] = df["rsi"].fillna(50.0)

    # ATR (14) — single True Range computation shared with ADX and Supertrend
    prev_close = df["close"].shift(1)
    high_low = df["high"] - df["low"]
    high_close = (df["high"] - prev_close).abs()
    low_close = (df["low"] - prev_close).abs()
    tr = np_mod.maximum(high_low, np_mod.maximum(high_close.fillna(0.0), low_close.fillna(0.0)))
    df["atr"] = tr.rolling(14).mean().bfill()

    # ADX(14) — market regime filter
    up_move = df["high"].diff()
    down_move = -df["low"].diff()
    plus_dm = np_mod.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np_mod.where((down_move > up_move) & (down_move > 0), down_move, 0.0)
    atr14 = tr.ewm(alpha=1 / 14, adjust=False).mean()
    plus_di = 100.0 * pd_mod.Series(plus_dm, index=df.index).ewm(alpha=1 / 14, adjust=False).mean() / atr14.replace(0, np_mod.nan)
    minus_di = 100.0 * pd_mod.Series(minus_dm, index=df.index).ewm(alpha=1 / 14, adjust=False).mean() / atr14.replace(0, np_mod.nan)
    dx = (100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np_mod.nan)).fillna(0.0)
    df["adx"] = dx.ewm(alpha=1 / 14, adjust=False).mean().fillna(0.0)
    df["regime"] = np_mod.where(df["adx"] >= 20.0, "TRENDING", "CHOPPY")

    # Supertrend (10, 2.0)
    st_line, st_dir = compute_supertrend(df, period=10, multiplier=2.0, tr=tr)
    df["supertrend"] = st_line
    df["st_dir"] = st_dir

    # Volume Spike ratio vs 20-bar average
    vol_ma = df["volume"].rolling(20).mean().replace(0, np_mod.nan)
    df["rel_vol"] = (df["volume"] / vol_ma).fillna(1.0)

    return df


def evaluate_index_signal(
    df,
    *,
    orb_window_start: str = "09:30",
    orb_window_end: str = "10:35",
    ema21_slope_atr_min: float = 0.12,
    entry_rsi_ceiling_long: float = 72.0,
    entry_rsi_floor_short: float = 28.0,
    setup3_rsi_floor_short: float = 30.0,
    indicator_fn: Optional[Callable] = None,
) -> Dict:
    """
    Fast-Strike 3-Minute Multi-Indicator Scalping Engine on Nifty 50:
    1) Setup 1 (ORB_IGNITE): Opening Range High/Low breakout confirmed by Supertrend(10,2) + VWAP + RSI.
    2) Setup 2 (SUPERTREND_FLIP): Fresh Supertrend(10,2) flip with EMA9 + VWAP + RSI bounds.
    3) Setup 3 (FAST_STRIKE_TREND): Triple-lock momentum trend scalp with EMA21 slope & exhaustion shields.
    """
    if df.empty or len(df) < 25:
        return {"signal": "NONE", "reason": "Insufficient candles"}

    df = (indicator_fn or compute_indicators)(df)
    curr = df.iloc[-1]
    prev = df.iloc[-2]

    close = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    vwap = float(curr["vwap"])
    rsi = float(curr["rsi"])
    atr = float(curr["atr"])
    st_dir = int(curr["st_dir"])
    prev_st_dir = int(prev["st_dir"])
    st_val = float(curr["supertrend"])
    macd_hist = float(curr["macd_hist"])
    prev_macd_hist = float(prev["macd_hist"])
    adx = float(curr.get("adx", 0.0))
    regime = str(curr.get("regime", "TRENDING"))

    # Regime filter — skip entries in choppy markets (ADX < 20)
    if regime == "CHOPPY":
        return {
            "signal": "NONE",
            "reason": f"[REGIME_FILTER] ADX={adx:.1f} < 20 → CHOPPY, no entry",
            "adx": round(adx, 1),
            "regime": regime,
        }

    # Compute today's Opening Range (first 2 bars of 3-min = 09:15 to 09:21 IST)
    today_date = df.index[-1].date()
    today_mask = (df["date"] == today_date) if "date" in df.columns else (df.index.date == today_date)
    today_bars = df[today_mask]
    orb_high, orb_low = None, None
    today_open = float(today_bars.iloc[0]["open"]) if not today_bars.empty else close
    if len(today_bars) >= 3:
        orb_slice = today_bars.iloc[:2]
        orb_high = float(orb_slice["high"].max())
        orb_low = float(orb_slice["low"].min())

    hhmm = df.index[-1].strftime("%H:%M")
    st_label = "GREEN" if st_dir == 1 else "RED"

    # GAP-DISTORTION SHIELD
    intraday_bull_ok = True
    intraday_bear_ok = True
    if orb_high and orb_low and hhmm <= "10:30":
        intraday_bull_ok = (close > orb_high) and (close > today_open) and (close > prev["close"])
        intraday_bear_ok = (close < orb_low) and (close < today_open) and (close < prev["low"]) and (curr["high"] <= prev["high"])

    # --- Setup 1: Morning Opening Range Breakout ---
    if orb_high and orb_low and (orb_window_start <= hhmm <= orb_window_end):
        if st_dir == 1 and intraday_bull_ok and prev["close"] <= orb_high * 1.0008 and close > ema9 and 54.0 <= rsi <= entry_rsi_ceiling_long:
            return {
                "signal": "LONG",
                "setup": "ORB_IGNITE",
                "confidence": 88.0,
                "spot": round(close, 2),
                "ema9": round(ema9, 2),
                "ema21": round(ema21, 2),
                "vwap": round(vwap, 2),
                "supertrend": round(st_val, 2),
                "st_dir": st_label,
                "rsi": round(rsi, 1),
                "atr": round(atr, 2),
                "reason": f"[ORB_IGNITE LONG] 3m Close {close:.1f} broke ORB High {orb_high:.1f} | ST(10,2)={st_label} ({st_val:.1f}) | RSI={rsi:.1f}",
            }
        if st_dir == -1 and intraday_bear_ok and prev["close"] >= orb_low * 0.9992 and close < ema9 and entry_rsi_floor_short <= rsi <= 46.0:
            return {
                "signal": "SHORT",
                "setup": "ORB_IGNITE",
                "confidence": 88.0,
                "spot": round(close, 2),
                "ema9": round(ema9, 2),
                "ema21": round(ema21, 2),
                "vwap": round(vwap, 2),
                "supertrend": round(st_val, 2),
                "st_dir": st_label,
                "rsi": round(rsi, 1),
                "atr": round(atr, 2),
                "reason": f"[ORB_IGNITE SHORT] 3m Close {close:.1f} broke ORB Low {orb_low:.1f} | ST(10,2)={st_label} ({st_val:.1f}) | RSI={rsi:.1f}",
            }

    # --- Setup 2: Supertrend (10,2) Fresh Flip + EMA9/VWAP Confirmation ---
    if st_dir == 1 and prev_st_dir == -1 and intraday_bull_ok and close > ema9 and close >= vwap and 53.0 <= rsi <= entry_rsi_ceiling_long:
        return {
            "signal": "LONG",
            "setup": "SUPERTREND_FLIP",
            "confidence": 85.0,
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[SUPERTREND_FLIP LONG] 3m ST(10,2) flipped GREEN @ {close:.1f} (> EMA9 {ema9:.1f}, RSI {rsi:.1f})",
        }
    if st_dir == -1 and prev_st_dir == 1 and intraday_bear_ok and close < ema9 and close <= vwap and entry_rsi_floor_short <= rsi <= 47.0:
        return {
            "signal": "SHORT",
            "setup": "SUPERTREND_FLIP",
            "confidence": 85.0,
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[SUPERTREND_FLIP SHORT] 3m ST(10,2) flipped RED @ {close:.1f} (< EMA9 {ema9:.1f}, RSI {rsi:.1f})",
        }

    # --- Setup 3: Triple-Lock Momentum Scalp ---
    ema21_slope_pts = float(curr["ema21"]) - float(df.iloc[-4]["ema21"]) if len(df) >= 4 else 0.0
    ema21_slope = ema21_slope_pts / atr if atr > 0 else 0.0

    bull_align = (
        (st_dir == 1)
        and intraday_bull_ok
        and (close > ema9 > ema21)
        and (close > vwap)
        and (55.0 <= rsi <= entry_rsi_ceiling_long)
        and (macd_hist > 0.0)
        and (ema21_slope >= ema21_slope_atr_min)
    )
    bull_spark = (close > prev["high"]) and (macd_hist > prev_macd_hist)

    bear_align = (
        (st_dir == -1)
        and intraday_bear_ok
        and (close < ema9 < ema21)
        and (close < vwap)
        and (setup3_rsi_floor_short <= rsi <= 44.0)
        and (macd_hist < 0.0)
        and (ema21_slope <= -ema21_slope_atr_min)
    )
    bear_spark = (close < prev["low"]) and (macd_hist < prev_macd_hist)

    if bull_align and bull_spark:
        return {
            "signal": "LONG",
            "setup": "FAST_STRIKE_TREND",
            "confidence": round(min(92.0, 68.0 + (rsi - 55.0)), 1),
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[FAST_STRIKE LONG] 3m Close {close:.1f} > EMA9 {ema9:.1f} > EMA21 {ema21:.1f} | ST={st_label} | RSI={rsi:.1f} | MACD_H={macd_hist:+.1f}",
        }
    elif bear_align and bear_spark:
        return {
            "signal": "SHORT",
            "setup": "FAST_STRIKE_TREND",
            "confidence": round(min(92.0, 68.0 + (45.0 - rsi)), 1),
            "spot": round(close, 2),
            "ema9": round(ema9, 2),
            "ema21": round(ema21, 2),
            "vwap": round(vwap, 2),
            "supertrend": round(st_val, 2),
            "st_dir": st_label,
            "rsi": round(rsi, 1),
            "atr": round(atr, 2),
            "reason": f"[FAST_STRIKE SHORT] 3m Close {close:.1f} < EMA9 {ema9:.1f} < EMA21 {ema21:.1f} | ST={st_label} | RSI={rsi:.1f} | MACD_H={macd_hist:+.1f}",
        }

    return {
        "signal": "NONE",
        "setup": "NONE",
        "confidence": 0.0,
        "spot": round(close, 2),
        "ema9": round(ema9, 2),
        "ema21": round(ema21, 2),
        "vwap": round(vwap, 2),
        "supertrend": round(st_val, 2),
        "st_dir": st_label,
        "rsi": round(rsi, 1),
        "atr": round(atr, 2),
        "reason": f"No 3m setup (Spot {close:.1f}, ST={st_label}@{st_val:.1f}, EMA9={ema9:.1f}, EMA21={ema21:.1f}, RSI={rsi:.1f}, MACD_H={macd_hist:+.1f})",
    }


def option_session_frame(df_opt, *, min_opt_session_bars: int = 5):
    """Current-session bars only, with EMA9/VWAP/Supertrend computed on those bars alone
    (no overnight-gap contamination). Returns empty frame if too few session bars."""
    pd_mod = _pd()
    np_mod = _np()
    if df_opt is None or df_opt.empty:
        return pd_mod.DataFrame()
    last_day = df_opt.index[-1].date()
    sess = df_opt[df_opt.index.date == last_day].copy()
    if len(sess) < min_opt_session_bars:
        return sess.iloc[0:0]
    sess["ema9"] = sess["close"].ewm(span=9, adjust=False).mean()
    typ_vol = ((sess["high"] + sess["low"] + sess["close"]) / 3.0) * sess["volume"]
    cum_vol = sess["volume"].cumsum().replace(0, np_mod.nan)
    sess["vwap"] = (typ_vol.cumsum() / cum_vol).fillna(sess["close"])
    st_line, st_dir = compute_supertrend(sess, period=10, multiplier=2.0)
    sess["supertrend"] = st_line
    sess["st_dir"] = st_dir
    return sess


def verify_option_chart_momentum(client, security_id: str, *, min_opt_session_bars: int = 5) -> Tuple[bool, str]:
    """
    Verify on the Option Contract's OWN 3-minute chart that:
    1) The option chart has >= min_opt_session_bars of today's session history.
    2) The option itself has positive momentum (`LTP >= EMA9` and `LTP >= VWAP` or `Supertrend == GREEN`).
    3) Anti-Spike Overextension Cap: `LTP <= EMA9 * 1.15`.
    """
    # 1-day lookback (days_back=1) avoids from_date==to_date edge cases on Dhan while still cutting
    # the prior 4-day payload; option_session_frame filters down to today's session bars.
    df_opt = client.fetch_candles(
        security_id, exchange_segment="NSE_FNO", instrument_type="OPTIDX",
        days_back=1, resample_tf="3min", require_current=True,
    )
    df_opt = option_session_frame(df_opt, min_opt_session_bars=min_opt_session_bars)
    if df_opt.empty:
        return False, f"OptChart Insufficient Session Bars (< {min_opt_session_bars} today) — refusing blind entry"
    curr = df_opt.iloc[-1]
    c = float(curr["close"])
    e9 = float(curr["ema9"])
    vwap = float(curr["vwap"])
    st_dir = int(curr["st_dir"])
    if e9 > 0 and c > e9 * 1.15:
        stretch_pct = (c / e9 - 1.0) * 100.0
        return False, f"OptChart Overextended +{stretch_pct:.1f}% above EMA9 ({c:.1f} vs EMA9 {e9:.1f}) — skipping spike top"
    if c >= e9 * 0.992 and (c >= vwap * 0.99 or st_dir == 1):
        return True, f"OptChart OK (LTP {c:.1f}, EMA9 {e9:.1f}, VWAP {vwap:.1f})"
    return False, f"OptChart Weak (LTP {c:.1f} < EMA9 {e9:.1f} & VWAP {vwap:.1f})"


def evaluate_equity_candidate(sym: str, sec_id: str, df, *, indicator_fn: Optional[Callable] = None) -> Optional[Dict]:
    """Score a single NSE equity's 3-min candle frame for LONG/SHORT Supertrend + volume setup."""
    if df.empty or len(df) < 25:
        return None
    # Cheap price gate before running full indicator suite
    if float(df.iloc[-1]["close"]) <= 40:
        return None
    df = (indicator_fn or compute_indicators)(df)
    curr = df.iloc[-1]
    prev = df.iloc[-2]

    close = float(curr["close"])
    ema9 = float(curr["ema9"])
    ema21 = float(curr["ema21"])
    vwap = float(curr["vwap"])
    rsi = float(curr["rsi"])
    atr = float(curr["atr"])
    rel_vol = float(curr["rel_vol"])
    st_dir = int(curr["st_dir"])

    if atr <= 0 or close <= 40:
        return None

    regime = str(curr.get("regime", "TRENDING"))
    if regime == "CHOPPY":
        return None

    # Long 3-min Supertrend + EMA + Volume Burst
    if st_dir == 1 and close > ema9 > ema21 and close > vwap and 57.0 <= rsi <= 76.0 and rel_vol >= 1.25 and close >= prev["high"]:
        score = (rel_vol * 20.0) + (rsi - 50.0)
        return {
            "symbol": sym,
            "security_id": sec_id,
            "exchange_segment": "NSE_EQ",
            "instrument_type": "EQUITY",
            "regime": regime,
            "direction": "LONG",
            "ltp": round(close, 2),
            "atr": round(atr, 2),
            "rsi": round(rsi, 1),
            "rel_vol": round(rel_vol, 2),
            "score": round(score, 2),
            "reason": f"{sym} 3m LONG (ST=GREEN, LTP {close:.2f} > VWAP {vwap:.2f}, RVol {rel_vol:.1f}x, RSI {rsi:.1f})",
        }

    # Short 3-min Supertrend + EMA + Volume Breakdown
    if st_dir == -1 and close < ema9 < ema21 and close < vwap and 24.0 <= rsi <= 43.0 and rel_vol >= 1.25 and close <= prev["low"]:
        score = (rel_vol * 20.0) + (50.0 - rsi)
        return {
            "symbol": sym,
            "security_id": sec_id,
            "exchange_segment": "NSE_EQ",
            "instrument_type": "EQUITY",
            "regime": regime,
            "direction": "SHORT",
            "ltp": round(close, 2),
            "atr": round(atr, 2),
            "rsi": round(rsi, 1),
            "rel_vol": round(rel_vol, 2),
            "score": round(score, 2),
            "reason": f"{sym} 3m SHORT (ST=RED, LTP {close:.2f} < VWAP {vwap:.2f}, RVol {rel_vol:.1f}x, RSI {rsi:.1f})",
        }
    return None


def get_survival_tier(net_equity: float, *, seed_capital: float = 30000.0, death_floor: float = 3300.0) -> Dict:
    """
    Dynamic position sizing & weapon selection based on current life force (distance above death floor).
    """
    life_remaining = max(0.0, net_equity - death_floor)
    life_pct = round((life_remaining / (seed_capital - death_floor)) * 100.0, 1)

    if net_equity <= death_floor:
        return {
            "tier": "DEAD",
            "life_pct": 0.0,
            "risk_per_trade_inr": 0.0,
            "daily_max_loss_inr": 0.0,
            "allowed_weapons": [],
        }
    elif net_equity < 8000.0:
        risk_inr = max(120.0, round(life_remaining * 0.08, 2))
        return {
            "tier": "CRITICAL_SURVIVAL (Equities Only)",
            "life_pct": life_pct,
            "risk_per_trade_inr": risk_inr,
            "daily_max_loss_inr": round(risk_inr * 2.0, 2),
            "allowed_weapons": ["EQUITY_5X"],
        }
    elif net_equity < 18000.0:
        risk_inr = round(net_equity * 0.025, 2)
        return {
            "tier": "WOUNDED_PREDATOR (Options + 5x Equities)",
            "life_pct": life_pct,
            "risk_per_trade_inr": risk_inr,
            "daily_max_loss_inr": round(net_equity * 0.045, 2),
            "allowed_weapons": ["OPTIONS", "EQUITY_5X"],
        }
    else:
        risk_inr = round(net_equity * 0.025, 2)
        return {
            "tier": "APEX_PREDATOR (Full Smart Combo)",
            "life_pct": life_pct,
            "risk_per_trade_inr": risk_inr,
            "daily_max_loss_inr": round(net_equity * 0.045, 2),
            "allowed_weapons": ["OPTIONS", "EQUITY_5X"],
        }
