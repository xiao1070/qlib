from __future__ import annotations

import time
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd

from qlib import init
from qlib.constant import REG_CN
from qlib.contrib.data.handler import Alpha158
from qlib.contrib.eva.alpha import calc_ic
from qlib.data.dataset import DatasetH
from qlib.data.dataset.handler import DataHandlerLP


ROOT = Path(__file__).resolve().parents[1]
OUTPUT_DIR = ROOT / "outputs"
DATA_URI = ROOT / "data" / "qlib_data" / "cn"
NUM_THREADS = 14


def build_candidates() -> list[dict]:
    base = {
        "objective": "mse",
        "num_threads": NUM_THREADS,
        "verbosity": -1,
        "seed": 42,
        "bagging_seed": 17,
        "feature_fraction_seed": 29,
        "deterministic": True,
        "force_col_wise": True,
    }
    specs = [
        ("baseline", 0.2, 210, 8, 20, 0.8879, 0.8789, 205.6999, 580.9768, 1, False, 0.0),
        ("lr02_l15_d4_mc500_ff60_l110", 0.02, 15, 4, 500, 0.6, 0.8, 0.1, 5, 1, False, 0.0),
        ("lr03_l15_d4_mc1000_ff70_l110", 0.03, 15, 4, 1000, 0.7, 0.8, 1, 10, 1, False, 0.0),
        ("lr05_l15_d4_mc500_ff50_l110", 0.05, 15, 4, 500, 0.5, 0.8, 1, 10, 1, False, 0.0),
        ("lr02_l31_d5_mc1000_ff60_l110", 0.02, 31, 5, 1000, 0.6, 0.8, 1, 10, 1, False, 0.0),
        ("lr03_l31_d5_mc1000_ff60_l110", 0.03, 31, 5, 1000, 0.6, 0.8, 1, 10, 1, False, 0.0),
        ("lr05_l31_d5_mc500_ff60_l520", 0.05, 31, 5, 500, 0.6, 0.8, 5, 20, 1, False, 0.0),
        ("lr02_l31_d5_mc2000_ff50_l550", 0.02, 31, 5, 2000, 0.5, 0.7, 5, 50, 1, False, 0.0),
        ("lr03_l63_d6_mc1000_ff70_l120", 0.03, 63, 6, 1000, 0.7, 0.8, 1, 20, 1, False, 0.0),
        ("lr05_l63_d6_mc1000_ff60_l10100", 0.05, 63, 6, 1000, 0.6, 0.8, 10, 100, 1, False, 0.0),
        ("lr02_l63_d6_mc2000_ff50_l530", 0.02, 63, 6, 2000, 0.5, 0.7, 5, 30, 1, False, 0.0),
        ("lr01_l31_d5_mc1000_ff80_l110", 0.01, 31, 5, 1000, 0.8, 0.9, 1, 10, 1, False, 0.0),
        ("lr01_l15_d4_mc2000_ff60_l530", 0.01, 15, 4, 2000, 0.6, 0.8, 5, 30, 1, False, 0.0),
        ("lr03_l31_d4_mc3000_ff50_l20100", 0.03, 31, 4, 3000, 0.5, 0.7, 20, 100, 1, False, 0.0),
        ("lr02_l63_d8_mc500_ff50_l10100", 0.02, 63, 8, 500, 0.5, 0.8, 10, 100, 1, False, 0.0),
        ("lr03_l31_d5_mc1000_ff30_l110", 0.03, 31, 5, 1000, 0.3, 0.8, 1, 10, 1, False, 0.0),
        ("lr02_l63_d6_mc2000_ff30_l530", 0.02, 63, 6, 2000, 0.3, 0.7, 5, 30, 1, False, 0.0),
        ("lr01_l31_d5_mc2000_ff40_l550", 0.01, 31, 5, 2000, 0.4, 0.6, 5, 50, 1, False, 0.0),
        ("lr02_l63_d6_mc3000_ff50_l20200", 0.02, 63, 6, 3000, 0.5, 0.7, 20, 200, 1, False, 0.0),
        ("lr03_l31_d5_mc1000_ff60_extra", 0.03, 31, 5, 1000, 0.6, 0.8, 1, 10, 1, True, 0.0),
        ("lr02_l63_d6_mc1000_ff60_extra", 0.02, 63, 6, 1000, 0.6, 0.8, 1, 10, 1, True, 0.0),
        ("lr02_l31_d5_mc1000_ff60_gain", 0.02, 31, 5, 1000, 0.6, 0.8, 1, 10, 1, False, 0.01),
        ("lr02_l31_d5_mc1000_ff60_smooth10", 0.02, 31, 5, 1000, 0.6, 0.8, 1, 10, 10, False, 0.0),
        ("lr02_l31_d5_mc1000_ff50_l530_smooth100", 0.02, 31, 5, 1000, 0.5, 0.8, 5, 30, 100, False, 0.0),
    ]

    candidates = []
    for (
        name,
        lr,
        leaves,
        depth,
        min_child,
        feature_fraction,
        bagging_fraction,
        l1,
        l2,
        path_or_bag_freq,
        extra_trees,
        min_gain,
    ) in specs:
        params = dict(base)
        params.update(
            {
                "learning_rate": lr,
                "num_leaves": leaves,
                "max_depth": depth,
                "min_data_in_leaf": min_child,
                "feature_fraction": feature_fraction,
                "bagging_fraction": bagging_fraction,
                "bagging_freq": 0 if name == "baseline" else 1,
                "lambda_l1": l1,
                "lambda_l2": l2,
                "min_split_gain": min_gain,
                "extra_trees": extra_trees,
            }
        )
        if "smooth10" in name:
            params["path_smooth"] = 10
        elif "smooth100" in name:
            params["path_smooth"] = 100
        candidates.append({"name": name, "params": params})
    return candidates


def prepare_fold(handler, train_segment: list[str], valid_segment: list[str]):
    dataset = DatasetH(
        handler=handler,
        segments={"train": train_segment, "valid": valid_segment},
    )
    train_df = dataset.prepare(
        "train", col_set=["feature", "label"], data_key=DataHandlerLP.DK_L
    )
    valid_df = dataset.prepare(
        "valid", col_set=["feature", "label"], data_key=DataHandlerLP.DK_L
    )
    feature_names = list(train_df["feature"].columns)
    x_train = np.ascontiguousarray(train_df["feature"].values, dtype=np.float32)
    y_train = np.ascontiguousarray(train_df["label"].values[:, 0], dtype=np.float32)
    x_valid = np.ascontiguousarray(valid_df["feature"].values, dtype=np.float32)
    y_valid = np.ascontiguousarray(valid_df["label"].values[:, 0], dtype=np.float32)
    valid_label = pd.DataFrame(
        {"label": y_valid},
        index=valid_df.index,
    )["label"]
    train_ds = lgb.Dataset(
        x_train,
        label=y_train,
        feature_name=feature_names,
        free_raw_data=False,
    )
    valid_ds = lgb.Dataset(
        x_valid,
        label=y_valid,
        reference=train_ds,
        free_raw_data=False,
    )
    train_ds.construct()
    valid_ds.construct()
    return {
        "train_ds": train_ds,
        "valid_ds": valid_ds,
        "x_valid": x_valid,
        "valid_label": valid_label,
        "n_train": len(train_df),
        "n_valid": len(valid_df),
    }


def run_candidate(candidate: dict, fold: dict, rounds: int, patience: int) -> dict:
    start = time.perf_counter()
    evals = {}
    callbacks = [
        lgb.early_stopping(patience, verbose=False),
        lgb.record_evaluation(evals),
    ]
    model = lgb.train(
        candidate["params"],
        fold["train_ds"],
        num_boost_round=rounds,
        valid_sets=[fold["valid_ds"]],
        valid_names=["valid"],
        callbacks=callbacks,
    )
    best_iteration = model.best_iteration or model.current_iteration()
    pred = pd.Series(
        model.predict(fold["x_valid"], num_iteration=best_iteration),
        index=fold["valid_label"].index,
        name="score",
    )
    ic, ric = calc_ic(pred, fold["valid_label"], date_col="datetime", dropna=True)
    metric_name = next(iter(evals["valid"]))
    valid_curve = evals["valid"][metric_name]
    best_index = max(min(best_iteration, len(valid_curve)) - 1, 0)
    return {
        "name": candidate["name"],
        "best_iteration": best_iteration,
        "valid_metric": metric_name,
        "valid_metric_best": float(valid_curve[best_index]),
        "IC": float(ic.mean()),
        "Rank_IC": float(ric.mean()),
        "ICIR": float(ic.mean() / ic.std()),
        "Rank_ICIR": float(ric.mean() / ric.std()),
        "elapsed_sec": round(time.perf_counter() - start, 2),
    }


def params_to_columns(params: dict) -> dict:
    keys = [
        "objective",
        "learning_rate",
        "num_leaves",
        "max_depth",
        "min_data_in_leaf",
        "feature_fraction",
        "bagging_fraction",
        "bagging_freq",
        "lambda_l1",
        "lambda_l2",
        "min_split_gain",
        "extra_trees",
        "path_smooth",
    ]
    return {key: params.get(key) for key in keys}


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    init(provider_uri=str(DATA_URI), region=REG_CN)
    print("Loading Alpha158 data through 2025-12-31; 2026 is excluded.", flush=True)
    handler = Alpha158(
        instruments="csi300",
        start_time="2017-01-01",
        end_time="2025-12-31",
        fit_start_time="2018-01-01",
        fit_end_time="2024-12-26",
    )

    dev_fold = prepare_fold(handler, ["2018-01-01", "2023-12-25"], ["2024-01-02", "2024-12-30"])
    print(
        f"Development fold ready: train={dev_fold['n_train']}, valid={dev_fold['n_valid']}",
        flush=True,
    )

    candidates = build_candidates()
    screen_rows = []
    for idx, candidate in enumerate(candidates, start=1):
        result = run_candidate(candidate, dev_fold, rounds=500, patience=60)
        result.update(params_to_columns(candidate["params"]))
        screen_rows.append(result)
        print(
            f"[screen {idx:02d}/{len(candidates)}] {result['name']}: "
            f"IC={result['IC']:.5f}, RankIC={result['Rank_IC']:.5f}, "
            f"RankICIR={result['Rank_ICIR']:.3f}, iter={result['best_iteration']}, "
            f"{result['elapsed_sec']}s",
            flush=True,
        )

    screen_df = pd.DataFrame(screen_rows).sort_values(
        ["Rank_IC", "IC"], ascending=False
    )
    screen_df.to_csv(OUTPUT_DIR / "lgb_tuning_screen_2024.csv", index=False)
    print("\nTop development candidates (2024):", flush=True)
    print(
        screen_df[["name", "IC", "Rank_IC", "Rank_ICIR", "best_iteration"]]
        .head(10)
        .to_string(index=False),
        flush=True,
    )

    del dev_fold
    val_fold = prepare_fold(handler, ["2018-01-01", "2024-12-26"], ["2025-01-02", "2025-12-29"])
    print(
        f"\nValidation fold ready: train={val_fold['n_train']}, valid={val_fold['n_valid']}",
        flush=True,
    )

    candidate_map = {candidate["name"]: candidate for candidate in candidates}
    shortlist = screen_df["name"].head(6).tolist()
    validation_rows = []
    for idx, name in enumerate(shortlist, start=1):
        candidate = candidate_map[name]
        result = run_candidate(candidate, val_fold, rounds=1200, patience=100)
        result.update(params_to_columns(candidate["params"]))
        screen_match = screen_df[screen_df["name"] == name].iloc[0]
        result["Rank_IC_2024"] = float(screen_match["Rank_IC"])
        result["IC_2024"] = float(screen_match["IC"])
        result["Rank_IC_2025"] = result.pop("Rank_IC")
        result["IC_2025"] = result.pop("IC")
        result["Rank_ICIR_2025"] = result.pop("Rank_ICIR")
        result["ICIR_2025"] = result.pop("ICIR")
        result["selection_score"] = 0.4 * result["Rank_IC_2024"] + 0.6 * result["Rank_IC_2025"]
        validation_rows.append(result)
        print(
            f"[valid {idx:02d}/{len(shortlist)}] {name}: "
            f"IC2025={result['IC_2025']:.5f}, RankIC2025={result['Rank_IC_2025']:.5f}, "
            f"RankICIR2025={result['Rank_ICIR_2025']:.3f}, "
            f"iter={result['best_iteration']}, {result['elapsed_sec']}s",
            flush=True,
        )

    val_df = pd.DataFrame(validation_rows).sort_values(
        ["selection_score", "Rank_ICIR_2025"], ascending=False
    )
    val_df.to_csv(OUTPUT_DIR / "lgb_tuning_validate_2025.csv", index=False)
    print("\nShortlist validation results (2024 + 2025):", flush=True)
    print(
        val_df[
            [
                "name",
                "IC_2024",
                "Rank_IC_2024",
                "IC_2025",
                "Rank_IC_2025",
                "Rank_ICIR_2025",
                "selection_score",
                "best_iteration",
            ]
        ].to_string(index=False),
        flush=True,
    )


if __name__ == "__main__":
    main()
