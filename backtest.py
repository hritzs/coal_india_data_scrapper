import os
import glob
import math
import itertools
import gc
import warnings
from concurrent.futures import ProcessPoolExecutor, as_completed

warnings.filterwarnings("ignore")

import numpy as np
import pandas as pd
import numba as nb
from tqdm import tqdm

try:
    import polars as pl
    HAS_POLARS = True
except ImportError:
    HAS_POLARS = False


# ============================================================
# 0. WORKER GLOBALS
# ============================================================

WORKER_ALLDATA = None
WORKER_IDV = None


def init_worker(alldata_path, idv_path):
    global WORKER_ALLDATA, WORKER_IDV

    WORKER_ALLDATA = pd.read_parquet(alldata_path)
    WORKER_ALLDATA['Date'] = pd.to_datetime(WORKER_ALLDATA['Date'], errors='coerce')
    WORKER_ALLDATA['EXPIRY_DT'] = pd.to_datetime(WORKER_ALLDATA['EXPIRY_DT'], errors='coerce')

    WORKER_IDV = pd.read_csv(idv_path)
    WORKER_IDV['Date'] = pd.to_datetime(WORKER_IDV['Date'], dayfirst=True, errors='coerce')
    WORKER_IDV = (
        WORKER_IDV
        .dropna(subset=['Date'])
        .sort_values('Date')
        .reset_index(drop=True)
    )


# ============================================================
# 1. GLOBAL HELPERS & KERNELS
# ============================================================

def get_close_details_before_date(allda, exp, dat, round_val=50):
    dat = pd.to_datetime(dat)
    exp = pd.to_datetime(exp)

    filtered = allda[(allda['EXPIRY_DT'] == exp) & (allda['Date'] < dat)]
    if filtered.empty:
        return None, None, None, None

    nearest_date = filtered['Date'].max()
    expdf = filtered[filtered['Date'] == nearest_date]
    if expdf.empty:
        return None, None, None, None

    future = expdf.iloc[0]['FUTURE']
    rounded_strike = round(future / round_val) * round_val

    strike_rows = expdf[expdf['STRIKE_PR'] == rounded_strike]
    ce_row = strike_rows[strike_rows['OPTION_TYP'] == 'CE']
    pe_row = strike_rows[strike_rows['OPTION_TYP'] == 'PE']

    if ce_row.empty or pe_row.empty:
        return None, None, None, None

    return ce_row.iloc[0]['CLOSE'], pe_row.iloc[0]['CLOSE'], future, rounded_strike


@nb.njit(fastmath=True)
def _norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / 1.4142135623730951))


@nb.njit(fastmath=True)
def _norm_pdf(x):
    return 0.3989422804014327 * math.exp(-0.5 * x * x)


@nb.njit(fastmath=True)
def _bs_price_kernel(is_call, S, K, T, r, sig):
    if T <= 0 or sig <= 0:
        return 0.0
    sqrt_T = math.sqrt(T)
    d1 = (math.log(S / K) + (r + 0.5 * sig**2) * T) / (sig * sqrt_T)
    d2 = d1 - sig * sqrt_T
    if is_call:
        return S * _norm_cdf(d1) - K * math.exp(-r * T) * _norm_cdf(d2)
    return K * math.exp(-r * T) * _norm_cdf(-d2) - S * _norm_cdf(-d1)


@nb.njit(fastmath=True)
def _iv_solver_kernel(is_call, price, S, K, T):
    if price <= 0 or T <= 0:
        return np.nan

    low, high = 1e-6, 5.0
    p_low = _bs_price_kernel(is_call, S, K, T, 0, low)
    p_high = _bs_price_kernel(is_call, S, K, T, 0, high)

    if p_low > price or p_high < price:
        return np.nan

    for _ in range(30):
        mid = (low + high) * 0.5
        p_mid = _bs_price_kernel(is_call, S, K, T, 0, mid)
        if abs(p_mid - price) < 1e-5:
            return mid
        if p_mid < price:
            low = mid
        else:
            high = mid

    return (low + high) * 0.5


@nb.njit
def distance_weighted_iv_numba(iv_values, time_seconds):
    n = len(iv_values)
    out = iv_values.copy()
    valid = ~np.isnan(out)
    valid_indices = np.where(valid)[0]

    if len(valid_indices) == 0:
        return out

    for i in range(n):
        if valid[i]:
            continue

        idx_pos = np.searchsorted(valid_indices, i)
        if idx_pos == 0 or idx_pos == len(valid_indices):
            continue

        p = valid_indices[idx_pos - 1]
        n_idx = valid_indices[idx_pos]
        d1 = abs(time_seconds[i] - time_seconds[p])
        d2 = abs(time_seconds[n_idx] - time_seconds[i])

        if (d1 + d2) > 0:
            out[i] = (out[p] * d2 + out[n_idx] * d1) / (d1 + d2)

    return out


def bs_price(opt, S, K, T, r, sig):
    return _bs_price_kernel(opt == 'call', float(S), float(K), float(T), float(r), float(sig))


def bs_delta(opt, S, K, T, r, sig):
    if T <= 0 or sig <= 0:
        return np.nan
    d1 = (np.log(S / K) + (r + 0.5 * sig**2) * T) / (sig * np.sqrt(T))
    return _norm_cdf(d1) if opt == 'call' else _norm_cdf(d1) - 1.0


def bs_gamma(S, K, T, r, sig):
    if T <= 0 or sig <= 0:
        return np.nan
    d1 = (np.log(S / K) + (r + 0.5 * sig**2) * T) / (sig * np.sqrt(T))
    return _norm_pdf(d1) / (S * sig * np.sqrt(T))


# ============================================================
# 2. FAST LOADER
# ============================================================

def load_tick_file_fast(file_path):
    if HAS_POLARS:
        try:
            lf = pl.scan_parquet(file_path)
            df = (
                lf.filter(
                    (pl.col("Symbol") == "NIFTY") & (pl.col("DTE") > 0)
                )
                .collect(streaming=True)
            )
            if df.height == 0:
                return pd.DataFrame()

            min_expiry = df.select(pl.col("Expiry").min()).item()
            df = df.filter(pl.col("Expiry") == min_expiry)
            if df.height == 0:
                return pd.DataFrame()

            out = df.to_pandas(use_pyarrow_extension_array=False)

        except Exception:
            out = pd.read_parquet(file_path)
            out = out[(out['Symbol'] == 'NIFTY') & (out['DTE'] > 0)].copy()
            if out.empty:
                return out
            out['Expiry'] = pd.to_datetime(out['Expiry'])
            expiry = out['Expiry'].min()
            out = out[out['Expiry'] == expiry].copy()
    else:
        out = pd.read_parquet(file_path)
        out = out[(out['Symbol'] == 'NIFTY') & (out['DTE'] > 0)].copy()
        if out.empty:
            return out
        out['Expiry'] = pd.to_datetime(out['Expiry'])
        expiry = out['Expiry'].min()
        out = out[out['Expiry'] == expiry].copy()

    out['Expiry'] = pd.to_datetime(out['Expiry'])

    if not pd.api.types.is_datetime64_any_dtype(out['Time_dt']):
        out['Time_dt'] = pd.to_datetime(out['Time_dt'])

    if 'Type' in out.columns:
        out['Type'] = out['Type'].astype('category')
    if 'Symbol' in out.columns:
        out['Symbol'] = out['Symbol'].astype('category')

    out['Second'] = out['Time_dt'].dt.time
    return out


# ============================================================
# 3. WORKER
# ============================================================

def process_single_file(file_path):
    global WORKER_ALLDATA, WORKER_IDV

    try:
        allda_ref = WORKER_ALLDATA
        idv_ref = WORKER_IDV

        PARAM_ROLL_DIV = [1, 1.5, 2, 0.2]
        PARAM_HEDGE_DIV = [57]
        PARAM_HEDGE_FRAC = [1.0, 0.5]
        PARAM_STR_D = [4, 5, 6]

        THETA_DEC_MUL = 1
        n_opt_seconds = 10
        n_fut_seconds = 3

        date_str = os.path.basename(os.path.dirname(file_path))

        df = load_tick_file_fast(file_path)
        if df.empty:
            return f"SKIPPED [{date_str}]: Empty df"

        expiry = df['Expiry'].min()

        day = int(date_str[:2])
        month = int(date_str[2:4])
        year = int(date_str[4:])
        base_date = pd.Timestamp(year=year, month=month, day=day)

        if allda_ref is None:
            return f"FAILED [{date_str}]: Alldata missing"

        ce_close, pe_close, ref_spot, ref_strike = get_close_details_before_date(
            allda_ref, expiry, base_date
        )
        if ce_close is None:
            return f"SKIPPED [{date_str}]: No str_base data"

        pstr = ce_close + pe_close
        days_start = (expiry - base_date).days + 1
        days_end = days_start - 1
        T_start = days_start / 365.0
        T_end = days_end / 365.0

        iv_c = _iv_solver_kernel(True, ce_close, ref_spot, ref_strike, T_start)
        iv_p = _iv_solver_kernel(False, pe_close, ref_spot, ref_strike, T_start)
        if math.isnan(iv_c):
            iv_c = 0.20
        if math.isnan(iv_p):
            iv_p = 0.20

        ce_end = _bs_price_kernel(True, ref_spot, ref_strike, T_end, 0, iv_c)
        pe_end = _bs_price_kernel(False, ref_spot, ref_strike, T_end, 0, iv_p)
        theta_total = (ce_end + pe_end) - pstr
        str_base = pstr + (theta_total * THETA_DEC_MUL)

        if idv_ref is None:
            return f"FAILED [{date_str}]: IDV missing"

        prev_rows = idv_ref[idv_ref['Date'] < base_date]
        if prev_rows.empty:
            return f"SKIPPED [{date_str}]: No IDV History"

        idv_threshold = prev_rows.iloc[-1]['IDV_With_Prev']
        dte = (expiry - base_date).days
        if dte == 0:
            idv_threshold /= 1.8
        elif dte == 1:
            idv_threshold /= 1.3

        start_ts = base_date.replace(hour=9, minute=17, second=0)
        end_ts = base_date.replace(hour=15, minute=27, second=0)

        idx_base = pd.DataFrame({'Time': pd.date_range(start_ts, end_ts, freq="1s")})
        idx_base['Second'] = idx_base['Time'].dt.time

        grp = df.groupby('Second', sort=False)
        idx_base['Underlying'] = idx_base['Second'].map(grp['UnderlyingLTP'].first())
        idx_base['UnderlyingBid'] = idx_base['Second'].map(grp['UnderlyingBid'].first())
        idx_base['UnderlyingAsk'] = idx_base['Second'].map(grp['UnderlyingAsk'].first())
        idx_base['DTE'] = idx_base['Second'].map(grp['DTE'].first())

        idx_base.dropna(subset=['Underlying'], inplace=True)
        idx_base.reset_index(drop=True, inplace=True)

        if idx_base.empty:
            return f"SKIPPED [{date_str}]: Empty index"

        idx_base['UnderlyingBid'] = idx_base['UnderlyingBid'].fillna(idx_base['Underlying'])
        idx_base['UnderlyingAsk'] = idx_base['UnderlyingAsk'].fillna(idx_base['Underlying'])
        idx_base['ATMStrike'] = round(idx_base.iloc[0]['Underlying'] / 50) * 50

        def _get_fut_exec(ser):
            return (
                ser.rolling(window=n_fut_seconds, min_periods=1)
                .mean()
                .shift(-(n_fut_seconds - 1))
                .fillna(ser)
            )

        idx_base['FutExecBid'] = _get_fut_exec(idx_base['UnderlyingBid'])
        idx_base['FutExecAsk'] = _get_fut_exec(idx_base['UnderlyingAsk'])

        strike_cache = {}
        strike_type_cache = {}

        req_cols = ['Strike', 'Type', 'Second', 'LTP', 'Bid', 'Ask']
        tmp = df[req_cols].copy()
        tmp['Strike'] = pd.to_numeric(tmp['Strike'], errors='coerce')
        tmp = tmp.dropna(subset=['Strike', 'Type', 'Second'])
        tmp = tmp.sort_values(['Strike', 'Type', 'Second'])

        for opt_type in ('CE', 'PE'):
            side = tmp[tmp['Type'] == opt_type]
            if side.empty:
                continue

            side = side.drop_duplicates(['Strike', 'Second'], keep='last')

            for strike in side['Strike'].unique():
                sdf = side[side['Strike'] == strike].set_index('Second')[['LTP', 'Bid', 'Ask']]
                strike_type_cache.setdefault(strike, {})[opt_type] = sdf

        del tmp
        gc.collect()

        def get_exact_iv_and_prices(strike, target_indices=None, full_idx=idx_base):
            cache_key = strike

            if cache_key not in strike_cache:
                temp_map = strike_type_cache.get(strike)
                if temp_map is None:
                    return None

                ce_src = temp_map.get('CE', pd.DataFrame())
                pe_src = temp_map.get('PE', pd.DataFrame())

                ce_maps = {c: ce_src[c].to_dict() for c in ['LTP', 'Bid', 'Ask'] if c in ce_src.columns}
                pe_maps = {c: pe_src[c].to_dict() for c in ['LTP', 'Bid', 'Ask'] if c in pe_src.columns}

                def _map_series(col):
                    ce_s = full_idx['Second'].map(ce_maps.get(col, {})).ffill().bfill()
                    pe_s = full_idx['Second'].map(pe_maps.get(col, {})).ffill().bfill()
                    return ce_s, pe_s

                ce_ltp, pe_ltp = _map_series('LTP')
                ce_bid, pe_bid = _map_series('Bid')
                ce_ask, pe_ask = _map_series('Ask')

                S_arr = full_idx['Underlying'].values
                T_use = np.maximum(full_idx['DTE'].values / 365.0, 1e-5)

                is_call_arr = S_arr < strike
                price_arr = np.where(is_call_arr, ce_ltp.values, pe_ltp.values)
                valid_mask = (~np.isnan(price_arr)) & (price_arr > 0.1)
                raw_iv = np.full(len(S_arr), np.nan)

                valid_idx = np.where(valid_mask)[0]
                for idx_i in valid_idx:
                    raw_iv[idx_i] = _iv_solver_kernel(
                        bool(is_call_arr[idx_i]),
                        float(price_arr[idx_i]),
                        float(S_arr[idx_i]),
                        float(strike),
                        float(T_use[idx_i])
                    )

                t_seconds = (
                    full_idx['Time'].dt.hour * 3600
                    + full_idx['Time'].dt.minute * 60
                    + full_idx['Time'].dt.second
                ).values.astype(np.float64)

                interp_iv = distance_weighted_iv_numba(raw_iv, t_seconds)
                mask_bad = (interp_iv > 2.0) | (interp_iv < 0.01)
                interp_iv[mask_bad] = np.nan
                interp_iv = pd.Series(interp_iv).ffill().bfill().values

                T_arr = np.maximum(full_idx['DTE'].values / 365.0, 1e-5)
                ce_theo = np.array([
                    bs_price('call', s, strike, t, 0, v)
                    for s, t, v in zip(S_arr, T_arr, interp_iv)
                ])
                pe_theo = np.array([
                    bs_price('put', s, strike, t, 0, v)
                    for s, t, v in zip(S_arr, T_arr, interp_iv)
                ])

                ce_ltp = ce_ltp.fillna(pd.Series(ce_theo, index=ce_ltp.index))
                pe_ltp = pe_ltp.fillna(pd.Series(pe_theo, index=pe_ltp.index))
                ce_bid = ce_bid.fillna(pd.Series(ce_theo, index=ce_bid.index))
                pe_bid = pe_bid.fillna(pd.Series(pe_theo, index=pe_bid.index))
                ce_ask = ce_ask.fillna(pd.Series(ce_theo, index=ce_ask.index))
                pe_ask = pe_ask.fillna(pd.Series(pe_theo, index=pe_ask.index))

                def _exec(s):
                    return (
                        s.rolling(window=n_opt_seconds, min_periods=1)
                        .mean()
                        .shift(-(n_opt_seconds - 1))
                        .fillna(s)
                    )

                strike_cache[cache_key] = {
                    'CEPRICE': ce_ltp.values,
                    'PEPRICE': pe_ltp.values,
                    'OTMIV': interp_iv,
                    'CEBID': ce_bid.values,
                    'PEBID': pe_bid.values,
                    'CEASK': ce_ask.values,
                    'PEASK': pe_ask.values,
                    'CEExecBid': _exec(ce_bid).values,
                    'PEExecBid': _exec(pe_bid).values,
                    'CEExecAsk': _exec(ce_ask).values,
                    'PEExecAsk': _exec(pe_ask).values,
                }

            payload = strike_cache[cache_key]

            if target_indices is None:
                return payload['OTMIV']

            return (
                payload['CEPRICE'][target_indices],
                payload['PEPRICE'][target_indices],
                payload['OTMIV'][target_indices],
                payload['CEBID'][target_indices],
                payload['PEBID'][target_indices],
                payload['CEASK'][target_indices],
                payload['PEASK'][target_indices],
                payload['CEExecBid'][target_indices],
                payload['PEExecBid'][target_indices],
                payload['CEExecAsk'][target_indices],
                payload['PEExecAsk'][target_indices],
            )

        idx_base['ATMRef'] = (idx_base['Underlying'] / 50).round() * 50
        unique_refs = idx_base['ATMRef'].unique()
        iv_map = {st: get_exact_iv_and_prices(st, target_indices=None) for st in unique_refs}

        del df
        gc.collect()

        idx_base['OTMIVRef'] = np.nan
        for st, iv_arr in iv_map.items():
            if iv_arr is None:
                continue
            m = idx_base['ATMRef'] == st
            idx_base.loc[m, 'OTMIVRef'] = iv_arr[m]

        ts = np.maximum(idx_base['DTE'].values / 365.0, 1e-5)
        idx_base['CERef'] = [
            bs_price('call', s, k, t, 0, v)
            for s, k, t, v in zip(idx_base['Underlying'], idx_base['ATMRef'], ts, idx_base['OTMIVRef'])
        ]
        idx_base['PERef'] = [
            bs_price('put', s, k, t, 0, v)
            for s, k, t, v in zip(idx_base['Underlying'], idx_base['ATMRef'], ts, idx_base['OTMIVRef'])
        ]

        cond = ((idx_base['CERef'] + idx_base['PERef']) > str_base) & (idx_base['OTMIVRef'] > idv_threshold)
        valid = idx_base[cond]
        if valid.empty:
            return f"SKIPPED [{date_str}]: Entry not met"

        real_start = valid.iloc[0]['Time']
        idx_base = idx_base[idx_base['Time'] >= real_start].reset_index(drop=True)
        if idx_base.empty:
            return f"SKIPPED [{date_str}]: No Data"

        idx_base['safe_idx'] = np.arange(len(idx_base))
        mins = pd.date_range(real_start, end_ts, freq="1min")
        tgt_mins = pd.Index([real_start]).union(mins)
        tgt_df = pd.DataFrame({'Time': tgt_mins})
        merged = pd.merge_asof(tgt_df, idx_base[['Time', 'safe_idx']], on='Time', direction='forward')

        tgt_idxs = merged['safe_idx'].dropna().astype(int).values
        tgt_idxs = np.unique(tgt_idxs)
        if len(idx_base) > 0:
            tgt_idxs = tgt_idxs[tgt_idxs < len(idx_base)]

        idx_base_initial = idx_base.iloc[tgt_idxs].copy().reset_index(drop=True)

        for roll_div in PARAM_ROLL_DIV:
            sim = idx_base_initial.copy()
            curr_strike = sim['ATMStrike'].iloc[0]

            out = get_exact_iv_and_prices(curr_strike, sim['safe_idx'].values.astype(int), idx_base)
            if out is None:
                continue

            (ce_l, pe_l, iv, cb, pb, ca, pa, cxb, pxb, cxa, pxa) = out

            sim['CEPRICE'] = ce_l
            sim['PEPRICE'] = pe_l
            sim['OTMIV'] = iv
            sim['CEBID'] = cb
            sim['PEBID'] = pb
            sim['CEASK'] = ca
            sim['PEASK'] = pa
            sim['CEExecBid'] = cxb
            sim['PEExecBid'] = pxb
            sim['CEExecAsk'] = cxa
            sim['PEExecAsk'] = pxa

            sim['Dist'] = np.abs(sim['Underlying'] - sim['ATMStrike'])
            flag_raw = (sim['Dist'] > ((sim['CERef'] + sim['PERef']) / roll_div)).astype(bool)
            sim['Flag'] = flag_raw & flag_raw.shift(1, fill_value=False)
            sim['Flag'] = sim['Flag'] & (sim['Time'].dt.hour >= 13)

            sim['map_idx'] = np.arange(len(sim))
            sim['LegacyExitCost'] = np.nan

            for _ in range(1):
                if not sim['Flag'].any():
                    break

                i = sim['Flag'].idxmax()
                new_st = sim.loc[i, 'ATMRef']
                exit_cost = sim.iloc[i]['CEExecAsk'] + sim.iloc[i]['PEExecAsk']

                hist = sim.iloc[:i + 1].copy()
                hist.iloc[-1, hist.columns.get_loc('Flag')] = False
                hist.loc[hist.index[-1], 'LegacyExitCost'] = exit_cost

                fwd = sim.iloc[i:].copy()
                fwd['ATMStrike'] = new_st

                out = get_exact_iv_and_prices(new_st, fwd['safe_idx'].values.astype(int), idx_base)
                if out is None:
                    break

                (ce_l, pe_l, iv, cb, pb, ca, pa, cxb, pxb, cxa, pxa) = out

                fwd['CEPRICE'] = ce_l
                fwd['PEPRICE'] = pe_l
                fwd['OTMIV'] = iv
                fwd['CEBID'] = cb
                fwd['PEBID'] = pb
                fwd['CEASK'] = ca
                fwd['PEASK'] = pa
                fwd['CEExecBid'] = cxb
                fwd['PEExecBid'] = pxb
                fwd['CEExecAsk'] = cxa
                fwd['PEExecAsk'] = pxa
                fwd['Dist'] = np.abs(fwd['Underlying'] - fwd['ATMStrike'])
                fwd['Flag'] = False

                sim = pd.concat([hist, fwd], ignore_index=True)

            idx_res = sim.copy()

            ts = np.maximum(idx_res['DTE'].values / 365.0, 1e-5)

            base_call_delta = np.array([
                bs_delta('call', s, k, t, 0, v)
                for s, k, t, v in zip(idx_res['Underlying'], idx_res['ATMStrike'], ts, idx_res['OTMIV'])
            ])
            base_put_delta = np.array([
                bs_delta('put', s, k, t, 0, v)
                for s, k, t, v in zip(idx_res['Underlying'], idx_res['ATMStrike'], ts, idx_res['OTMIV'])
            ])
            base_gamma_arr = np.array([
                bs_gamma(s, k, t, 0, v)
                for s, k, t, v in zip(idx_res['Underlying'], idx_res['ATMStrike'], ts, idx_res['OTMIV'])
            ])

            idx_res['BaseCallDelta'] = -base_call_delta
            idx_res['BasePutDelta'] = -base_put_delta
            idx_res['BaseOptDelta'] = idx_res['BaseCallDelta'] + idx_res['BasePutDelta']
            idx_res['BaseOptGamma'] = -2.0 * base_gamma_arr

            idx_res['ATMStraddle'] = idx_res['CEPRICE'] + idx_res['PEPRICE']
            idx_res['PrevATMStraddle'] = idx_res['ATMStraddle'].shift(1)
            idx_res['PrevOTMIV'] = idx_res['OTMIV'].shift(1)
            idx_res['StraddleUp'] = idx_res['ATMStraddle'] > idx_res['PrevATMStraddle']
            idx_res['IVUp'] = idx_res['OTMIV'] > idx_res['PrevOTMIV']

            hedging_combinations = list(itertools.product(PARAM_HEDGE_DIV, PARAM_HEDGE_FRAC, PARAM_STR_D))

            for h_div, h_frac, s_d in hedging_combinations:
                df_h = idx_res.copy()

                raw_pts = np.minimum(
                    (df_h['OTMIVRef'] / h_div) * df_h['Underlying'],
                    (df_h['CERef'] + df_h['PERef']) / s_d
                )
                floor_val = 0.0008 * df_h['Underlying']
                df_h['PtsAllowed'] = np.maximum(raw_pts, floor_val)

                def hedging_process_inner(df, hedge_div, hedge_frac):
                    df = df.copy()

                    df['chunk_id'] = df['ATMStrike'].ne(df['ATMStrike'].shift()).cumsum()

                    df['OptPnL'] = np.nan
                    for c in df['chunk_id'].unique():
                        m = df['chunk_id'] == c
                        sub = df.loc[m]
                        entry = sub.iloc[0]['CEExecBid'] + sub.iloc[0]['PEExecBid']
                        final = sub.index[-1]
                        lexit = sub.iloc[-1]['LegacyExitCost']
                        ex_cost = lexit if pd.notna(lexit) else (sub.iloc[-1]['CEExecAsk'] + sub.iloc[-1]['PEExecAsk'])
                        pnl = entry - (sub['CEASK'] + sub['PEASK'])
                        pnl.loc[final] = entry - ex_cost
                        base_prev = df.loc[df['chunk_id'] == (c - 1), 'OptPnL'].iloc[-1] if c > 1 else 0.0
                        df.loc[m, 'OptPnL'] = pnl + base_prev

                    df['HedgeCallTrade'] = 0.0
                    df['HedgePutTrade'] = 0.0
                    df['HedgeCallCumPos'] = 0.0
                    df['HedgePutCumPos'] = 0.0
                    df['HedgeCallCashFlow'] = 0.0
                    df['HedgePutCashFlow'] = 0.0
                    df['HedgeCallDelta'] = 0.0
                    df['HedgePutDelta'] = 0.0
                    df['HedgeCallGamma'] = 0.0
                    df['HedgePutGamma'] = 0.0
                    df['HedgeOptDelta'] = 0.0
                    df['HedgeOptGamma'] = 0.0
                    df['NetDelta'] = df['BaseOptDelta'].copy()
                    df['NetGamma'] = df['BaseOptGamma'].copy()
                    df['PtsOut'] = np.where(
                        np.abs(df['NetGamma']) > 1e-12,
                        np.abs(df['NetDelta'] / df['NetGamma']),
                        np.nan
                    )

                    def recompute_from(start_idx):
                        sub_idx = df.index[df.index >= start_idx]
                        if len(sub_idx) == 0:
                            return

                        ts_loc = np.maximum(df.loc[sub_idx, 'DTE'].values / 365.0, 1e-5)
                        s_arr = df.loc[sub_idx, 'Underlying'].values
                        k_arr = df.loc[sub_idx, 'ATMStrike'].values
                        iv_arr = df.loc[sub_idx, 'OTMIV'].values

                        cdel = np.array([
                            bs_delta('call', s, k, t, 0, v)
                            for s, k, t, v in zip(s_arr, k_arr, ts_loc, iv_arr)
                        ])
                        pdel = np.array([
                            bs_delta('put', s, k, t, 0, v)
                            for s, k, t, v in zip(s_arr, k_arr, ts_loc, iv_arr)
                        ])
                        gam = np.array([
                            bs_gamma(s, k, t, 0, v)
                            for s, k, t, v in zip(s_arr, k_arr, ts_loc, iv_arr)
                        ])

                        hc = df.loc[sub_idx, 'HedgeCallCumPos'].values
                        hp = df.loc[sub_idx, 'HedgePutCumPos'].values

                        df.loc[sub_idx, 'HedgeCallDelta'] = hc * cdel
                        df.loc[sub_idx, 'HedgePutDelta'] = hp * pdel
                        df.loc[sub_idx, 'HedgeCallGamma'] = hc * gam
                        df.loc[sub_idx, 'HedgePutGamma'] = hp * gam

                        df.loc[sub_idx, 'HedgeOptDelta'] = (
                            df.loc[sub_idx, 'HedgeCallDelta'].values +
                            df.loc[sub_idx, 'HedgePutDelta'].values
                        )
                        df.loc[sub_idx, 'HedgeOptGamma'] = (
                            df.loc[sub_idx, 'HedgeCallGamma'].values +
                            df.loc[sub_idx, 'HedgePutGamma'].values
                        )

                        df.loc[sub_idx, 'NetDelta'] = (
                            df.loc[sub_idx, 'BaseOptDelta'].values +
                            df.loc[sub_idx, 'HedgeOptDelta'].values
                        )
                        df.loc[sub_idx, 'NetGamma'] = (
                            df.loc[sub_idx, 'BaseOptGamma'].values +
                            df.loc[sub_idx, 'HedgeOptGamma'].values
                        )

                        df.loc[sub_idx, 'PtsOut'] = np.where(
                            np.abs(df.loc[sub_idx, 'NetGamma'].values) > 1e-12,
                            np.abs(df.loc[sub_idx, 'NetDelta'].values / df.loc[sub_idx, 'NetGamma'].values),
                            np.nan
                        )

                    for c in df['chunk_id'].unique():
                        m = df['chunk_id'] == c
                        idxs = list(df.index[m])
                        if not idxs:
                            continue

                        it = 0
                        while True:
                            breach_rows = df.loc[idxs]
                            breach_rows = breach_rows[
                                breach_rows['PtsOut'] > breach_rows['PtsAllowed']
                            ]

                            if breach_rows.empty:
                                break

                            i = breach_rows.index[0]
                            nd = df.loc[i, 'NetDelta']
                            pa = df.loc[i, 'PtsAllowed']
                            ng = df.loc[i, 'NetGamma']

                            if pd.isna(ng) or abs(ng) < 1e-12:
                                break

                            vol_up = bool(df.loc[i, 'StraddleUp']) or bool(df.loc[i, 'IVUp'])

                            t_now = max(df.loc[i, 'DTE'] / 365.0, 1e-5)
                            s_now = df.loc[i, 'Underlying']
                            k_now = df.loc[i, 'ATMStrike']
                            iv_now = df.loc[i, 'OTMIV']

                            cdel_now = bs_delta('call', s_now, k_now, t_now, 0, iv_now)
                            pdel_now = bs_delta('put', s_now, k_now, t_now, 0, iv_now)

                            target_nd = (1 - hedge_frac) * pa * ng
                            target_nd = target_nd if nd < 0 else -target_nd
                            req_chg = target_nd - nd

                            if nd < 0:
                                if vol_up:
                                    u_del = max(cdel_now, 1e-6)
                                    qty = abs(req_chg) / u_del
                                    px = df.loc[i, 'CEExecAsk']
                                    df.loc[i, 'HedgeCallTrade'] += qty
                                    df.loc[i:, 'HedgeCallCumPos'] += qty
                                    df.loc[i, 'HedgeCallCashFlow'] += -qty * px
                                else:
                                    u_del = max(abs(pdel_now), 1e-6)
                                    qty = abs(req_chg) / u_del
                                    px = df.loc[i, 'PEExecBid']
                                    df.loc[i, 'HedgePutTrade'] -= qty
                                    df.loc[i:, 'HedgePutCumPos'] -= qty
                                    df.loc[i, 'HedgePutCashFlow'] += qty * px
                            else:
                                if vol_up:
                                    u_del = max(abs(pdel_now), 1e-6)
                                    qty = abs(req_chg) / u_del
                                    px = df.loc[i, 'PEExecAsk']
                                    df.loc[i, 'HedgePutTrade'] += qty
                                    df.loc[i:, 'HedgePutCumPos'] += qty
                                    df.loc[i, 'HedgePutCashFlow'] += -qty * px
                                else:
                                    u_del = max(cdel_now, 1e-6)
                                    qty = abs(req_chg) / u_del
                                    px = df.loc[i, 'CEExecBid']
                                    df.loc[i, 'HedgeCallTrade'] -= qty
                                    df.loc[i:, 'HedgeCallCumPos'] -= qty
                                    df.loc[i, 'HedgeCallCashFlow'] += qty * px

                            recompute_from(i)

                            it += 1
                            if it > 100:
                                break

                    df['HedgeCallCashCum'] = df['HedgeCallCashFlow'].cumsum()
                    df['HedgePutCashCum'] = df['HedgePutCashFlow'].cumsum()

                    df['HedgeCallMTM'] = np.where(
                        df['HedgeCallCumPos'] >= 0,
                        df['HedgeCallCumPos'] * df['CEBID'],
                        df['HedgeCallCumPos'] * df['CEASK']
                    )
                    df['HedgePutMTM'] = np.where(
                        df['HedgePutCumPos'] >= 0,
                        df['HedgePutCumPos'] * df['PEBID'],
                        df['HedgePutCumPos'] * df['PEASK']
                    )

                    last = df.index[-1]

                    if df.loc[last, 'HedgeCallCumPos'] > 0:
                        df.loc[last, 'HedgeCallCashFlow'] += df.loc[last, 'HedgeCallCumPos'] * df.loc[last, 'CEBID']
                    elif df.loc[last, 'HedgeCallCumPos'] < 0:
                        df.loc[last, 'HedgeCallCashFlow'] += df.loc[last, 'HedgeCallCumPos'] * df.loc[last, 'CEASK']

                    if df.loc[last, 'HedgePutCumPos'] > 0:
                        df.loc[last, 'HedgePutCashFlow'] += df.loc[last, 'HedgePutCumPos'] * df.loc[last, 'PEBID']
                    elif df.loc[last, 'HedgePutCumPos'] < 0:
                        df.loc[last, 'HedgePutCashFlow'] += df.loc[last, 'HedgePutCumPos'] * df.loc[last, 'PEASK']

                    df['HedgeCallCashCum'] = df['HedgeCallCashFlow'].cumsum()
                    df['HedgePutCashCum'] = df['HedgePutCashFlow'].cumsum()
                    df.loc[last, 'HedgeCallMTM'] = 0.0
                    df.loc[last, 'HedgePutMTM'] = 0.0

                    df['HedgeOptPnL'] = (
                        df['HedgeCallCashCum'] +
                        df['HedgePutCashCum'] +
                        df['HedgeCallMTM'] +
                        df['HedgePutMTM']
                    )
                    df['TotPnL'] = df['OptPnL'] + df['HedgeOptPnL']
                    return df

                final_res = hedging_process_inner(df_h, h_div, h_frac)

                base_output_dir = r"\\172.16.1.85\Shared\Hritik\result_files"
                folder_name = f"rd{roll_div}_hd{h_div}_hf{h_frac}_sd{s_d}"
                specific_out_dir = os.path.join(base_output_dir, folder_name)
                os.makedirs(specific_out_dir, exist_ok=True)

                final_res.to_parquet(
                    os.path.join(specific_out_dir, f"indexdf{date_str}.parquet"),
                    index=False
                )

                del df_h, final_res
                gc.collect()

            del sim, idx_res
            gc.collect()

        del idx_base, idx_base_initial, strike_cache, strike_type_cache, iv_map
        gc.collect()

        return f"SUCCESS [{date_str}]"

    except Exception as e:
        import traceback
        traceback.print_exc()
        return f"FAILED [{os.path.basename(os.path.dirname(file_path))}]: {str(e)}"


# ============================================================
# 4. MAIN
# ============================================================

def main():
    path_alldata = r"\\172.16.1.85\Shared\Harshil\MOAS\Alldata.parquet"
    path_idv = r"\\172.16.1.85\Shared\Harshil\nifty_idv_history.csv"

    if not os.path.exists(path_alldata):
        print(f"Missing file: {path_alldata}")
        return

    if not os.path.exists(path_idv):
        print(f"Missing file: {path_idv}")
        return

    root_dir = r"\\172.16.1.85\Shared\TickDataIV"
    pattern = os.path.join(root_dir, "*", "NIFTY.parquet")
    all_files = glob.glob(pattern)

    print(f"Found {len(all_files)} files to process.")

    max_workers = 2
    print(f"Using {max_workers} worker processes.")

    results_log = []

    with ProcessPoolExecutor(
        max_workers=max_workers,
        initializer=init_worker,
        initargs=(path_alldata, path_idv)
    ) as executor:
        futures = {
            executor.submit(process_single_file, f): f
            for f in all_files
        }

        pbar = tqdm(
            as_completed(futures),
            total=len(futures),
            desc="Processing",
            unit="file",
            dynamic_ncols=True
        )

        for future in pbar:
            try:
                result = future.result()
            except Exception as e:
                result = f"FAILED: {e}"

            results_log.append(result)
            pbar.set_postfix_str(result[:80], refresh=True)

    success = sum(1 for r in results_log if r.startswith("SUCCESS"))
    skipped = sum(1 for r in results_log if r.startswith("SKIPPED"))
    failed = sum(1 for r in results_log if r.startswith("FAILED"))

    print(f"\nDone. SUCCESS={success} SKIPPED={skipped} FAILED={failed}")


if __name__ == "__main__":
    main()