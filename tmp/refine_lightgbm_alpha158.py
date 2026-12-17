from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from tune_lightgbm_alpha158 import (  # noqa: E402
    DATA_URI,
    NUM_THREADS,
    OUTPUT_DIR,
    params_to_columns,
    prepare_fold,
    run_candidate,
)
from qlib import init  # noqa: E402
from qlib.constant import REG_CN  # noqa: E402
from qlib.contrib.data.handler import Alpha158  # noqa: E402


def make_candidate(
    name: str,
    *,
    lr: float,
    leaves: int,
    depth: int,
    min_data: int,
    feature_fraction: float,
    bagging_fraction: float,
    l1: float,
    l2: float,
    bagging_freq: int,
    extra_trees: bool,
) -> dict:
    params = {
        "objective": "mse",
        "num_threads": NUM_THREADS,
        "verbosity": -1,
        "seed": 42,
        "bagging_seed": 17,
        "feature_fraction_seed": 29,
        "deterministic": True,
        "force_col_wise": True,
        "learning_rate": lr,
        "num_leaves": leaves,
        "max_depth": depth,
        "min_data_in_leaf": min_data,
        "feature_fraction": feature_fraction,
        "bagging_fraction": bagging_fraction,
        "bagging_freq": bagging_freq,
        "lambda_l1": l1,
        "lambda_l2": l2,
        "extra_trees": extra_trees,
    }
    return {"name": name, "params": params}


def build_refinement_candidates() -> list[dict]:
    common = {
        "lr": 0.02,
        "leaves": 63,
        "depth": 6,
        "min_data": 1000,
        "feature_fraction": 0.6,
        "bagging_fraction": 0.8,
        "l1": 1.0,
        "l2": 10.0,
        "bagging_freq": 1,
        "extra_trees": True,
    }
    candidates = [
        make_candidate(
            "baseline_original",
            lr=0.2,
            leaves=210,
            depth=8,
            min_data=20,
            feature_fraction=0.8879,
            bagging_fraction=0.8789,
            l1=205.6999,
            l2=580.9768,
            bagging_freq=0,
            extra_trees=False,
        ),
        make_candidate("extra_base", **common),
    ]
    variants = [
        ("extra_lr03", {"lr": 0.03}),
        ("extra_lr01", {"lr": 0.01}),
        ("extra_lr015", {"lr": 0.015}),
        ("extra_l31_d5", {"leaves": 31, "depth": 5}),
        ("extra_l127_d7", {"leaves": 127, "depth": 7}),
        ("extra_mc500", {"min_data": 500}),
        ("extra_mc2000", {"min_data": 2000}),
        ("extra_ff35", {"feature_fraction": 0.35}),
        ("extra_ff45", {"feature_fraction": 0.45}),
        ("extra_ff75", {"feature_fraction": 0.75}),
        ("extra_bag60", {"bagging_fraction": 0.6}),
        ("extra_bag90_reg", {"bagging_fraction": 0.9, "l1": 5.0, "l2": 30.0}),
        ("extra_mc2000_ff45_l530", {"min_data": 2000, "feature_fraction": 0.45, "l1": 5.0, "l2": 30.0}),
        ("extra_l31_lr01_ff45", {"leaves": 31, "depth": 5, "lr": 0.01, "feature_fraction": 0.45}),
    ]
    for name, overrides in variants:
        candidates.append(make_candidate(name, **{**common, **overrides}))
    return candidates


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    init(provider_uri=str(DATA_URI), region=REG_CN)
    handler = Alpha158(
        instruments="csi300",
        start_time="2017-01-01",
        end_time="2025-12-31",
        fit_start_time="2018-01-01",
        fit_end_time="2024-12-26",
    )
    folds = {
        "2023": (["2018-01-01", "2022-12-26"], ["2023-01-03", "2023-12-28"]),
        "2024": (["2018-01-01", "2023-12-25"], ["2024-01-02", "2024-12-30"]),
        "2025": (["2018-01-01", "2024-12-26"], ["2025-01-02", "2025-12-29"]),
    }
    prepared_folds = {}
    for year, (train_seg, valid_seg) in folds.items():
        prepared_folds[year] = prepare_fold(handler, train_seg, valid_seg)
        print(
            f"Fold {year}: train={prepared_folds[year]['n_train']}, "
            f"valid={prepared_folds[year]['n_valid']}",
            flush=True,
        )

    candidates = build_refinement_candidates()
    rows = []
    for idx, candidate in enumerate(candidates, start=1):
        result_row = {
            "name": candidate["name"],
            **params_to_columns(candidate["params"]),
        }
        fold_rank_ics = []
        fold_ics = []
        fold_rank_icirs = []
        for year, fold in prepared_folds.items():
            result = run_candidate(candidate, fold, rounds=1000, patience=100)
            result_row[f"IC_{year}"] = result["IC"]
            result_row[f"Rank_IC_{year}"] = result["Rank_IC"]
            result_row[f"Rank_ICIR_{year}"] = result["Rank_ICIR"]
            result_row[f"iter_{year}"] = result["best_iteration"]
            result_row[f"sec_{year}"] = result["elapsed_sec"]
            fold_rank_ics.append(result["Rank_IC"])
            fold_ics.append(result["IC"])
            fold_rank_icirs.append(result["Rank_ICIR"])
        result_row["mean_Rank_IC"] = sum(fold_rank_ics) / len(fold_rank_ics)
        result_row["min_Rank_IC"] = min(fold_rank_ics)
        result_row["mean_IC"] = sum(fold_ics) / len(fold_ics)
        result_row["mean_Rank_ICIR"] = sum(fold_rank_icirs) / len(fold_rank_icirs)
        rows.append(result_row)
        print(
            f"[{idx:02d}/{len(candidates)}] {candidate['name']}: "
            f"meanRankIC={result_row['mean_Rank_IC']:.5f}, "
            f"minRankIC={result_row['min_Rank_IC']:.5f}, "
            f"meanIC={result_row['mean_IC']:.5f}, "
            f"iters={result_row['iter_2023']}/{result_row['iter_2024']}/{result_row['iter_2025']}",
            flush=True,
        )

    result_df = pd.DataFrame(rows).sort_values(
        ["mean_Rank_IC", "min_Rank_IC"], ascending=False
    )
    output_path = OUTPUT_DIR / "lgb_tuning_rolling_2023_2025.csv"
    result_df.to_csv(output_path, index=False)
    print("\nRolling validation ranking:", flush=True)
    print(
        result_df[
            [
                "name",
                "Rank_IC_2023",
                "Rank_IC_2024",
                "Rank_IC_2025",
                "mean_Rank_IC",
                "min_Rank_IC",
                "mean_Rank_ICIR",
            ]
        ]
        .head(15)
        .to_string(index=False),
        flush=True,
    )
    print(f"\nSaved: {output_path}", flush=True)


if __name__ == "__main__":
    main()
