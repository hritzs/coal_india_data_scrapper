import os
import glob
import re
import traceback
import pandas as pd
import numpy as np
import multiprocessing as mp
from itertools import product
from datetime import datetime

# ============================================================
# CONFIG
# ============================================================

BASE_INPUT_ROOT = r"\\172.16.1.85\Shared\Hritik\result_files"
BASE_OUTPUT_ROOT = r"\\172.16.1.85\Shared\Hritik\result_files_summary"

ALLDATA_PATH = r"\\172.16.1.85\Shared\Harshil\MOAS\Alldata.parquet"
DIST_SUMMARY_PATH = r"\\172.16.1.85\Shared\Harshil\NiftyDistance\nifty_distance_summary.parquet"
DIST_DAY_GLOB = r"\\172.16.1.85\Shared\Harshil\NiftyDistance\nifty_distance_*.parquet"

MAX_WORKERS = 8

BPS_LIST = [90]
SL_LIST = [11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
LOW_IV_LIST = [0.06, 0.07]
HIGH_IV_LIST = [0.3, 0.5]

WORKER_ALLDATA = None


# ============================================================
# WORKER INIT
# ============================================================

def init_worker(alldata_path):
    global WORKER_ALLDATA
    WORKER_ALLDATA = pd.read_parquet(alldata_path)
    WORKER_ALLDATA["Date"] = pd.to_datetime(WORKER_ALLDATA["Date"], errors="coerce")
    WORKER_ALLDATA["EXPIRY_DT"] = pd.to_datetime(WORKER_ALLDATA["EXPIRY_DT"], errors="coerce")


# ============================================================
# HELPERS
# ============================================================

def load_distance_summary():
    df = pd.read_parquet(DIST_SUMMARY_PATH)
    if not pd.api.types.is_datetime64_any_dtype(df["Date"]):
        df["Date"] = pd.to_datetime(df["Date"], errors="coerce")
    return df


def build_distday_thresholds():
    distsummary = load_distance_summary()
    distday_thresholds = {}

    for f in glob.glob(DIST_DAY_GLOB):
        m = re.search(r"nifty_distance_(\d{8})", os.path.basename(f))
        if not m:
            continue

        raw = m.group(1)

        try:
            build_dt = pd.Timestamp(datetime.strptime(raw, "%d%m%Y"))
        except Exception:
            continue

        row = distsummary[distsummary["Date"] == build_dt]
        if row.empty:
            continue

        rolling_avg = row["RollingAvg_10"].iloc[0]
        if pd.isna(rolling_avg):
            continue

        dist_limit = int(rolling_avg) * 10

        try:
            distday = pd.read_parquet(f)
        except Exception as e:
            print(f"Failed reading distance file {f}: {e}")
            continue

        if "Distance" not in distday.columns or "Time" not in distday.columns:
            continue

        over_limit_times = distday.loc[distday["Distance"] > dist_limit, "Time"]
        threshold_time = over_limit_times.iloc[0] if not over_limit_times.empty else None

        distday_thresholds[build_dt.strftime("%Y-%m-%d")] = threshold_time

    print(f"Loaded threshold times for {len(distday_thresholds)} dates.")
    return distday_thresholds


def extract_date_from_filename(file_path):
    fname = os.path.basename(file_path)
    m = re.search(r"indexdf(\d{8})", fname)
    if not m:
        return None

    raw = m.group(1)

    try:
        return pd.Timestamp(datetime.strptime(raw, "%d%m%Y"))
    except Exception:
        pass

    try:
        return pd.Timestamp(datetime.strptime(raw, "%Y%m%d"))
    except Exception:
        return None


def get_close_details_before_date(allda, dat, round_val=100):
    dat = pd.to_datetime(dat)

    date_filtered = allda[allda["Date"] < dat]
    if date_filtered.empty:
        return None, None, None

    valid_exp = date_filtered[date_filtered["EXPIRY_DT"] >= dat]
    if valid_exp.empty:
        return None, None, None

    exp = valid_exp["EXPIRY_DT"].min()
    filtered = date_filtered[date_filtered["EXPIRY_DT"] == exp]
    if filtered.empty:
        return None, None, None

    nearest_date = filtered["Date"].max()
    expdf = filtered[filtered["Date"] == nearest_date]
    if expdf.empty:
        return None, None, None

    future = expdf.iloc[0]["FUTURE"]
    rounded_strike = round(future / round_val) * round_val

    strike_rows = expdf[expdf["STRIKE_PR"] == rounded_strike]
    ce_row = strike_rows[strike_rows["OPTION_TYP"] == "CE"]
    pe_row = strike_rows[strike_rows["OPTION_TYP"] == "PE"]

    if ce_row.empty or pe_row.empty:
        return None, None, None

    ce_close = ce_row.iloc[0]["CLOSE"]
    pe_close = pe_row.iloc[0]["CLOSE"]
    ce_iv = ce_row.iloc[0].get("IV", np.nan)
    pe_iv = pe_row.iloc[0].get("IV", np.nan)

    if pd.isna(ce_iv) and pd.isna(pe_iv):
        iv = None
    elif pd.isna(ce_iv):
        iv = pe_iv
    elif pd.isna(pe_iv):
        iv = ce_iv
    else:
        iv = (ce_iv + pe_iv) / 2.0

    return ce_close, pe_close, iv


def process_file(df, bp, sl, low_iv, high_iv, build_dt, distday_thresholds):
    global WORKER_ALLDATA

    if df is None or df.empty:
        return None

    df = df.copy()

    if "ATMRef" not in df.columns:
        df["ATMRef"] = (df["Underlying"] / 50).round() * 50

    first = df.iloc[0]

    first_iv = first.get("OTMIV", np.nan)
    if pd.isna(first_iv):
        return None

    if first_iv < low_iv or first_iv > high_iv:
        return None

    build_dt_str = pd.Timestamp(build_dt).strftime("%Y-%m-%d")
    threshold_time = distday_thresholds.get(build_dt_str)

    condition_loss = df["TotPnL"] < (-sl / 10000.0 * df["Underlying"])
    condition_profit = df["TotPnL"] > (bp / 10000.0 * df["Underlying"])
    roll_mask = ((df["ATMStrike"] != df["ATMStrike"].shift()).cumsum() - 1) > 12

    if threshold_time is not None:
        condition_dist = df["Time"] > threshold_time
    else:
        condition_dist = pd.Series(False, index=df.index)

    condition_absstr = (
        ((df["CERef"] + df["PERef"]) - np.abs(df["ATMRef"] - df["Underlying"]))
        < (0.0004 * df["Underlying"])
    )

    exit_mask = condition_loss | condition_profit | condition_dist | condition_absstr | roll_mask

    xrow = df.loc[exit_mask].iloc[0] if exit_mask.any() else df.iloc[-1]

    if pd.notna(first["Underlying"]) and first["Underlying"] != 0:
        pnl_normalized = xrow["TotPnL"] * 25000 / first["Underlying"]
    else:
        pnl_normalized = xrow["TotPnL"]

    ce_close, pe_close, prev_iv = get_close_details_before_date(WORKER_ALLDATA, build_dt, round_val=100)

    return {
        "BuildDate": pd.Timestamp(build_dt),
        "Underlying": first.get("Underlying"),
        "DTE": first.get("DTE"),
        "PrevStraddle": ce_close + pe_close if ce_close is not None and pe_close is not None else None,
        "BuildStraddle": first.get("CEPRICE", np.nan) + first.get("PEPRICE", np.nan),
        "PrevIV": prev_iv,
        "BuildIV": first_iv,
        "Strike": first.get("ATMStrike"),
        "ExitStraddle": xrow.get("CEPRICE", np.nan) + xrow.get("PEPRICE", np.nan),
        "ExitIV": xrow.get("OTMIV"),
        "ExitStrike": xrow.get("ATMStrike"),
        "PnL": pnl_normalized,
        "BP": bp,
        "SL": sl,
        "low_iv": low_iv,
        "high_iv": high_iv,
    }


def summarize_trades(summary_df):
    summary_df = summary_df.sort_values("BuildDate").reset_index(drop=True)
    summary_df["CumulativePnL"] = summary_df["PnL"].cumsum()
    summary_df["PeakPnL"] = summary_df["CumulativePnL"].cummax()
    summary_df["Drawdown"] = summary_df["PeakPnL"] - summary_df["CumulativePnL"]

    total_trades = len(summary_df)
    wins = int((summary_df["PnL"] > 0).sum())
    losses = int((summary_df["PnL"] < 0).sum())
    win_rate = wins / total_trades if total_trades > 0 else np.nan

    return {
        "TotalTrades": total_trades,
        "Wins": wins,
        "Losses": losses,
        "WinRate": win_rate,
        "AvgPnL": summary_df["PnL"].mean() if total_trades else np.nan,
        "FinalCumulativePnL": summary_df["CumulativePnL"].iloc[-1] if total_trades else np.nan,
        "MaxDrawdown": summary_df["Drawdown"].max() if total_trades else np.nan,
    }


def worker(params):
    bp, sl, low_iv, high_iv, preloaded_data, distday_thresholds, output_folder = params

    summaries = []

    for file_path, df in preloaded_data.items():
        try:
            build_dt = extract_date_from_filename(file_path)
            if build_dt is None:
                continue

            result = process_file(
                df=df,
                bp=bp,
                sl=sl,
                low_iv=low_iv,
                high_iv=high_iv,
                build_dt=build_dt,
                distday_thresholds=distday_thresholds
            )

            if result is not None:
                summaries.append(result)

        except Exception as e:
            print(f"Error processing {file_path} [BP={bp}, SL={sl}, low_iv={low_iv}, high_iv={high_iv}]: {e}")
            traceback.print_exc()

    if not summaries:
        return None

    summary_df = pd.DataFrame(summaries)
    summary_df["BuildDate"] = pd.to_datetime(summary_df["BuildDate"], errors="coerce")
    summary_df = summary_df.dropna(subset=["BuildDate"]).sort_values("BuildDate").reset_index(drop=True)

    if summary_df.empty:
        return None

    summary_df["CumulativePnL"] = summary_df["PnL"].cumsum()
    summary_df["PeakPnL"] = summary_df["CumulativePnL"].cummax()
    summary_df["Drawdown"] = summary_df["PeakPnL"] - summary_df["CumulativePnL"]

    tag = f"BP{bp}_SL{sl}_lowIV{low_iv}_highIV{high_iv}_TV_4Bps"
    parquet_path = os.path.join(output_folder, f"summary_{tag}.parquet")
    excel_path = os.path.join(output_folder, f"summary_{tag}.xlsx")

    summary_df.to_parquet(parquet_path, index=False)
    summary_df.to_excel(excel_path, index=False)

    stats = summarize_trades(summary_df)
    stats.update({
        "BP": bp,
        "SL": sl,
        "low_iv": low_iv,
        "high_iv": high_iv,
        "SummaryFile": parquet_path
    })

    print(f"Saved summary: {parquet_path}")
    return stats


def get_input_files(input_folder):
    files = []
    for f in glob.glob(os.path.join(input_folder, "indexdf*.parquet")):
        dt = extract_date_from_filename(f)
        if dt is None:
            continue
        if dt.year < 2021:
            continue
        files.append(f)
    return sorted(files)


def preload_data(files):
    preloaded = {}
    for f in files:
        try:
            df = pd.read_parquet(f)
            if not df.empty:
                preloaded[f] = df
        except Exception as e:
            print(f"Failed to preload {f}: {e}")
    return preloaded


def process_input_folder(input_folder, distday_thresholds):
    folder_name = os.path.basename(input_folder)

    output_folder = os.path.join(BASE_OUTPUT_ROOT, folder_name)
    os.makedirs(output_folder, exist_ok=True)

    master_file = os.path.join(output_folder, "MasterSummary.parquet")
    master_excel = os.path.join(output_folder, "MasterSummary.xlsx")

    print(f"\nProcessing folder: {input_folder}")
    print(f"Summary output folder: {output_folder}")

    files = get_input_files(input_folder)
    preloaded_data = preload_data(files)

    print(f"Loaded {len(preloaded_data)} files from {folder_name}")

    if not preloaded_data:
        print("No valid files found. Skipping.")
        return

    param_combinations = list(product(BPS_LIST, SL_LIST, LOW_IV_LIST, HIGH_IV_LIST))
    worker_params = [
        (bp, sl, low_iv, high_iv, preloaded_data, distday_thresholds, output_folder)
        for bp, sl, low_iv, high_iv in param_combinations
    ]

    with mp.Pool(
        processes=MAX_WORKERS,
        initializer=init_worker,
        initargs=(ALLDATA_PATH,)
    ) as pool:
        results = pool.map(worker, worker_params)

    results = [r for r in results if r is not None]
    if not results:
        print(f"No summaries generated for folder {folder_name}")
        return

    master_df = pd.DataFrame(results)
    master_df = master_df.sort_values(
        ["FinalCumulativePnL", "MaxDrawdown"],
        ascending=[False, True]
    ).reset_index(drop=True)

    master_df.to_parquet(master_file, index=False, compression="snappy")
    master_df.to_excel(master_excel, index=False)

    print(f"Master summary saved to {master_file}")


def main():
    if not os.path.exists(BASE_INPUT_ROOT):
        print(f"Missing input root: {BASE_INPUT_ROOT}")
        return

    if not os.path.exists(ALLDATA_PATH):
        print(f"Missing Alldata file: {ALLDATA_PATH}")
        return

    os.makedirs(BASE_OUTPUT_ROOT, exist_ok=True)

    distday_thresholds = build_distday_thresholds()

    input_folders = [f.path for f in os.scandir(BASE_INPUT_ROOT) if f.is_dir()]
    input_folders = sorted(input_folders)

    print(f"Found {len(input_folders)} strategy folders.")

    for input_folder in input_folders:
        try:
            process_input_folder(input_folder, distday_thresholds)
        except Exception as e:
            print(f"Failed processing folder {input_folder}: {e}")
            traceback.print_exc()


if __name__ == "__main__":
    main()