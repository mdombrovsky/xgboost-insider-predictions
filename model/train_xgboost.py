"""Train and evaluate XGBoost models for the configured market-adjusted return horizons."""

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from statistics import mean
from tempfile import TemporaryDirectory
from time import monotonic

import numpy as np
import optuna
import pandas as pd
import pyarrow as pa
import xgboost as xgb
from pyarrow.parquet import read_schema
from sklearn.metrics import root_mean_squared_error

from features.company_day_schema import PURCHASE_FILING_RECENCY_COLUMN
from features.paths import INSIDER_PURCHASE_COMPANY_DAY_FILE_PATH
from model.config import MODEL_CONFIGS, ModelColumns, resolve_model_columns
from model.paths import (
    INSIDER_PURCHASE_XGBOOST_DECILES_FILE_PATH,
    INSIDER_PURCHASE_XGBOOST_RANKING_FILE_PATH,
    insider_purchase_xgboost_file_path,
)
from model.ranking_evaluation import RankingEvaluation, evaluate_ranking

VALIDATION_START = pd.Timestamp("2020-01-01")
TEST_START = pd.Timestamp("2023-01-01")
THREADS = 8
CROSS_FOLD_VALIDATION_YEARS = [
    2017,
    2018,
    2019,
    2020,
    2021,
]
MAX_ROUNDS_TRAINING = 5000
OPTUNA_TRIALS = 50


_ValidationFold = tuple[int, pd.DataFrame, pd.Series, pd.DataFrame, pd.Series]
_PURCHASE_ELIGIBILITY_ATTRIBUTE = "require_purchase_within_days"


def train_xgboost(
    X_train: pd.DataFrame,
    y_train: pd.Series,
    rounds: int = MAX_ROUNDS_TRAINING,
    *,
    validation: tuple[pd.DataFrame, pd.Series] | None = None,
    params: dict | None = None,
) -> xgb.XGBRegressor:
    if rounds < 1:
        raise ValueError("rounds must be positive")

    model_params = {
        "tree_method": "hist",
        "max_depth": 4,
        "learning_rate": 0.05,
        "n_jobs": THREADS,
        "random_state": 42,
        **(params or {}),
        "n_estimators": rounds,
        "objective": "reg:squarederror",
        "eval_metric": "rmse",
    }
    model = xgb.XGBRegressor(**model_params)
    if validation is None:
        return model.fit(X_train, y_train)

    # if validation is provided, set early stopping with a patience of 15 rounds
    model.set_params(callbacks=[xgb.callback.EarlyStopping(rounds=15, save_best=True)])
    return model.fit(X_train, y_train, eval_set=[validation], verbose=25)


# Split a DataFrame into two subsets based on a cutoff date, purging rows within a lookforward window
# For example, if the cutoff_date is 2021-01-01 and lookforward_days is 30, rows with dates from 2020-12-02 to 2020-12-31 will be purged from the left split.
def _split_with_purge_based_on_date(
    data: pd.DataFrame,
    lookforward_days: int,
    cutoff_date: pd.Timestamp,
    *,
    end_date: pd.Timestamp | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    if lookforward_days < 0:
        raise ValueError("lookforward_days must be non-negative")

    dates = pd.to_datetime(data["date"])
    purge_date = cutoff_date - pd.Timedelta(days=lookforward_days)
    right_rows = dates >= cutoff_date
    if end_date is not None:
        right_rows &= dates < end_date

    left = data.loc[dates < purge_date].copy()
    right = data.loc[right_rows].copy()

    return left, right


def _read_model_data(
    path: Path,
    schema: pa.Schema,
    columns: list[str],
    *,
    filters: list[tuple[str, str, int | date]] | None,
) -> pd.DataFrame:
    # Downcast during the Parquet scan, before building the pandas DataFrame.
    training_schema = pa.schema(
        [field.with_type(pa.float32()) if pa.types.is_float64(field.type) else field for field in schema],
        metadata=schema.metadata,
    )
    data = pd.read_parquet(path, engine="pyarrow", columns=columns, filters=filters, schema=training_schema)
    # Pandas can introduce float64 through stored metadata or integer columns with nulls.
    for name in data.select_dtypes(include=np.float64).columns:
        data[name] = data[name].astype(np.float32)
    return data


def _purchase_eligibility_bounds(require_purchase_within_days: int | None):
    if require_purchase_within_days is None:
        return None
    if type(require_purchase_within_days) is not int or require_purchase_within_days < 1:
        raise ValueError("require_purchase_within_days must be None or a positive integer")
    return 1, require_purchase_within_days


def _eligible_company_days(data: pd.DataFrame, require_purchase_within_days: int | None) -> pd.DataFrame:
    bounds = _purchase_eligibility_bounds(require_purchase_within_days)
    if bounds is None:
        return data
    return data.loc[data[PURCHASE_FILING_RECENCY_COLUMN].between(*bounds).fillna(False)]


def score_company_days(model: xgb.XGBRegressor, data: pd.DataFrame) -> pd.Series:
    """Predict for rows eligible under the saved model's rule, including rows with pending targets."""
    booster = model.get_booster()
    setting = booster.attr(_PURCHASE_ELIGIBILITY_ATTRIBUTE)
    if setting is None:
        raise ValueError("Model is missing its company-day eligibility setting. Retrain on a current export.")
    eligible = _eligible_company_days(data, json.loads(setting))
    if eligible.empty:
        return pd.Series(index=eligible.index, dtype=float, name="predicted")
    predictions = model.predict(eligible.loc[:, booster.feature_names])
    return pd.Series(predictions, index=eligible.index, name="predicted")


def _valid_targets(target: pd.Series) -> pd.Series:
    return np.isfinite(target).fillna(False)


def _split_features_and_target(data: pd.DataFrame, columns: ModelColumns) -> tuple[pd.DataFrame, pd.Series]:
    target = data[columns.target_column]
    valid = _valid_targets(target)
    return data.loc[valid, list(columns.feature_columns)], target.loc[valid]


def _generate_cross_validation_folds(
    data: pd.DataFrame,
    lookforward_days: int,
    columns: ModelColumns,
) -> list[_ValidationFold]:

    folds = []
    fold_count = len(CROSS_FOLD_VALIDATION_YEARS)

    for fold_number, year in enumerate(CROSS_FOLD_VALIDATION_YEARS, start=1):
        print(f"Preparing walk-forward fold {fold_number}/{fold_count} ({year} validation)", flush=True)
        cutoff_date = pd.Timestamp(year=year, month=1, day=1)
        # Only use 1 year for validation
        end_date = cutoff_date + pd.DateOffset(years=1)

        train, validation = _split_with_purge_based_on_date(
            data,
            lookforward_days,
            cutoff_date,
            end_date=end_date,
        )

        X_train, y_train = _split_features_and_target(train, columns)
        X_val, y_val = _split_features_and_target(validation, columns)

        if y_train.empty or y_val.empty:
            raise ValueError(f"Empty fold for {year}")

        folds.append((year, X_train, y_train, X_val, y_val))

    return folds


def _do_walk_forward_cross_validation(
    folds: list[_ValidationFold], params: dict, *, trial_label: str
) -> tuple[float, int]:
    rmses = []
    rounds_list = []

    for fold_number, (year, X_train, y_train, X_val, y_val) in enumerate(folds, start=1):
        fold_label = f"{trial_label}, fold {fold_number}/{len(folds)} ({year} validation)"
        print(
            f"{fold_label} started with {len(y_train):,} training rows and {len(y_val):,} validation rows",
            flush=True,
        )
        started_at = monotonic()
        model = train_xgboost(
            X_train=X_train,
            y_train=y_train,
            validation=(X_val, y_val),
            params=params,
        )
        best_rmse = model.best_score
        best_round = model.best_iteration + 1
        rmses.append(best_rmse)
        rounds_list.append(best_round)
        print(
            f"{fold_label} finished in {monotonic() - started_at:.1f}s "
            f"(best RMSE {best_rmse:.4f} at round {best_round:,})",
            flush=True,
        )

    return mean(rmses), int(mean(rounds_list))


def _do_hyperparameter_selection(
    data: pd.DataFrame,
    lookforward_days: int,
    columns: ModelColumns,
    n_trials: int = OPTUNA_TRIALS,
) -> tuple[dict, pd.DataFrame]:

    cross_validation_folds = _generate_cross_validation_folds(
        data=data,
        lookforward_days=lookforward_days,
        columns=columns,
    )

    def objective(trial: optuna.Trial) -> float:
        params = {
            "max_depth": trial.suggest_int("max_depth", 3, 12),
            "learning_rate": trial.suggest_float("learning_rate", 0.01, 0.1, log=True),
            "min_child_weight": trial.suggest_int("min_child_weight", 1, 80),
            "subsample": trial.suggest_float("subsample", 0.6, 1.0),
            "colsample_bytree": trial.suggest_float("colsample_bytree", 0.6, 1.0),
            "reg_lambda": trial.suggest_float("reg_lambda", 0.1, 20, log=True),
            "reg_alpha": trial.suggest_float("reg_alpha", 0, 5),
        }

        rmse, rounds = _do_walk_forward_cross_validation(
            folds=cross_validation_folds,
            params=params,
            trial_label=f"Trial {trial.number + 1}/{n_trials}",
        )

        trial.set_user_attr("rounds", rounds)

        return rmse

    study = optuna.create_study(
        direction="minimize",
        sampler=optuna.samplers.TPESampler(seed=42),
    )

    print(f"Starting Optuna search with a trial budget of {n_trials:,}", flush=True)
    study.optimize(objective, n_trials=n_trials)

    best_params = {
        **study.best_params,
        "rounds": study.best_trial.user_attrs["rounds"],
    }

    return best_params, study.trials_dataframe()


def _load_or_select_hyperparameters(
    training_set: pd.DataFrame,
    lookforward_days: int,
    hyperparameters_path: Path,
    *,
    columns: ModelColumns,
) -> dict:
    if hyperparameters_path.exists():
        print(f"Loading hyperparameters from {hyperparameters_path}", flush=True)
        best_params = json.loads(hyperparameters_path.read_text(encoding="utf-8"))
        if not isinstance(best_params, dict) or type(best_params.get("rounds")) is not int or best_params["rounds"] < 1:
            raise ValueError(f"Expected hyperparameters with positive integer rounds in {hyperparameters_path}")
        return best_params

    best_params, trials_df = _do_hyperparameter_selection(
        data=training_set,
        lookforward_days=lookforward_days,
        columns=columns,
        n_trials=OPTUNA_TRIALS,
    )
    # Publish the cache atomically so an interrupted write cannot leave a partial JSON file.
    with TemporaryDirectory(dir=hyperparameters_path.parent) as directory:
        temporary_path = Path(directory) / hyperparameters_path.name
        temporary_path.write_text(json.dumps(best_params, indent=2) + "\n", encoding="utf-8")
        temporary_path.replace(hyperparameters_path)
    print(f"Saved hyperparameters to {hyperparameters_path}", flush=True)
    print(f"Trials dataframe:\n{trials_df}", flush=True)
    return best_params


def _train_and_evaluate_model(
    data: pd.DataFrame,
    lookforward_days: int,
    hyperparameters_path: Path,
    *,
    columns: ModelColumns,
    require_purchase_within_days: int | None = None,
) -> tuple[xgb.XGBRegressor, float, RankingEvaluation]:
    data = _eligible_company_days(data, require_purchase_within_days)
    print(
        f"Preparing date splits with a {lookforward_days}-day purge before the {TEST_START.date()} holdout", flush=True
    )
    training_set, test_set = _split_with_purge_based_on_date(data, lookforward_days, TEST_START)
    training_set.drop(columns=columns.raw_return_column, inplace=True)
    print(f"Date splits ready with {len(training_set):,} training rows and {len(test_set):,} holdout rows", flush=True)
    if any(not _valid_targets(split[columns.target_column]).any() for split in (training_set, test_set)):
        raise ValueError(f"The {lookforward_days}-day model needs eligible, labeled training and holdout rows")

    best_params = _load_or_select_hyperparameters(training_set, lookforward_days, hyperparameters_path, columns=columns)
    print(f"Best hyperparameters: {best_params}", flush=True)
    params = best_params.copy()
    rounds = params.pop("rounds")
    X_train, y_train = _split_features_and_target(training_set, columns)

    print(f"Fitting the final model on {len(y_train):,} labeled rows for {rounds:,} boosting rounds", flush=True)
    fit_started_at = monotonic()
    model = train_xgboost(
        X_train=X_train,
        y_train=y_train,
        rounds=rounds,
        params=params,
    )
    print(f"Final fit finished in {monotonic() - fit_started_at:.1f}s. Preparing the holdout evaluation", flush=True)
    model.get_booster().set_attr(**{_PURCHASE_ELIGIBILITY_ATTRIBUTE: json.dumps(require_purchase_within_days)})
    rmse, ranking = _evaluate_model(model, test_set, columns)
    return model, rmse, ranking


def _evaluate_model(
    model: xgb.XGBRegressor, test_set: pd.DataFrame, columns: ModelColumns
) -> tuple[float, RankingEvaluation]:
    test_set = test_set.reset_index(drop=True)
    X_test, y_test = _split_features_and_target(test_set, columns)
    if y_test.empty:
        raise ValueError(f"Evaluation of {columns.target_column} needs eligible, labeled holdout rows")

    print(f"Scoring {len(y_test):,} labeled holdout rows", flush=True)
    y_pred = model.predict(X_test)

    # The prediction index identifies the scored rows in the full holdout, including gaps for missing targets.
    ranking_rows = test_set[["date", "cik"]].assign(
        predicted=pd.Series(y_pred, index=y_test.index),
        adjusted_return=test_set[columns.target_column],
        raw_return=test_set[columns.raw_return_column],
    )
    ranking = evaluate_ranking(ranking_rows)

    rmse = root_mean_squared_error(y_test, y_pred)
    return rmse, ranking


def _evaluate_saved_model(
    data: pd.DataFrame, model_path: Path, columns: ModelColumns, *, require_purchase_within_days: int | None
) -> tuple[float, RankingEvaluation]:
    print(f"Loading saved model from {model_path}", flush=True)
    model = xgb.XGBRegressor(n_jobs=THREADS)
    model.load_model(model_path)
    booster = model.get_booster()
    if booster.feature_names != list(columns.feature_columns):
        raise ValueError(
            f"The ordered features in saved model {model_path} differ from MODEL_CONFIGS. "
            "Retrain the model or restore the configuration used to train it."
        )
    setting = booster.attr(_PURCHASE_ELIGIBILITY_ATTRIBUTE)
    if setting is not None and json.loads(setting) != require_purchase_within_days:
        raise ValueError(
            f"MODEL_CONFIGS expects {_PURCHASE_ELIGIBILITY_ATTRIBUTE}={require_purchase_within_days} "
            f"for {model_path}. The saved value is {setting}."
        )

    holdout = data.loc[pd.to_datetime(data["date"]) >= TEST_START]
    test_set = _eligible_company_days(holdout, require_purchase_within_days)
    return _evaluate_model(model, test_set, columns)


def _write_evaluation_csv(path: Path, records: list[dict[str, str | int | float]]) -> None:
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary_path = Path(directory) / path.name
        pd.DataFrame(records).to_csv(temporary_path, index=False)
        temporary_path.replace(path)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, epilog="The decile CSV reports raw returns and the mean CRSP benchmark in percent."
    )
    parser.add_argument("--input-file", type=Path, default=INSIDER_PURCHASE_COMPANY_DAY_FILE_PATH)
    parser.add_argument(
        "--output-file",
        type=Path,
        help="path for the first model. Later models add their name to the stem. "
        "The evaluation CSVs replace this path's extension with .ranking.csv and .deciles.csv.",
    )
    parser.add_argument(
        "--evaluation-only",
        action="store_true",
        help="load the saved model for each MODEL_CONFIGS entry and regenerate the holdout reports",
    )
    args = parser.parse_args()

    started_at = monotonic()
    model_paths = {}
    for index, name in enumerate(MODEL_CONFIGS):
        if args.output_file is None:
            model_path = insider_purchase_xgboost_file_path(name)
        elif index == 0:
            model_path = args.output_file
        else:
            model_path = args.output_file.with_stem(f"{args.output_file.stem}_{name}")
        if args.evaluation_only and not model_path.is_file():
            raise FileNotFoundError(f"Missing saved model for MODEL_CONFIGS entry {name!r}: {model_path}")
        model_paths[name] = model_path

    print(f"Reading the schema for {args.input_file}", flush=True)
    schema = read_schema(args.input_file)
    lookforward_unit = (schema.metadata or {}).get(b"lookforward_unit")
    if lookforward_unit not in (None, b"calendar_days"):
        raise ValueError("The trainer requires calendar-day return targets.")
    available_columns = set(schema.names)
    columns_by_model = {name: resolve_model_columns(config) for name, config in MODEL_CONFIGS.items()}
    for name, columns in columns_by_model.items():
        missing_columns = [column for column in columns.read_columns if column not in available_columns]
        if missing_columns:
            raise ValueError(
                f"Dataset is missing columns for model {name}: {', '.join(missing_columns)}. "
                "Regenerate the company-day export with the current feature generator."
            )

    results = []
    ranking_records: list[dict[str, str | int | float]] = []
    decile_records: list[dict[str, str | int | float]] = []
    for name, config in MODEL_CONFIGS.items():
        columns = columns_by_model[name]
        lookforward_days = config["lookforward_days"]
        eligibility_days = config["require_purchase_within_days"]
        bounds = _purchase_eligibility_bounds(eligibility_days)
        filters: list[tuple[str, str, int | date]] = []
        if bounds is not None:
            filters.extend(
                [
                    (PURCHASE_FILING_RECENCY_COLUMN, ">=", bounds[0]),
                    (PURCHASE_FILING_RECENCY_COLUMN, "<=", min(bounds[1], np.iinfo(np.int32).max)),
                ]
            )
        if args.evaluation_only and pa.types.is_date(schema.field("date").type):
            filters.append(("date", ">=", TEST_START.date()))
        data = _read_model_data(args.input_file, schema, columns.read_columns, filters=filters or None)
        model_path = model_paths[name]
        lookbacks = ", ".join(map(str, config["lookback_days"]))
        action = "Evaluating" if args.evaluation_only else "Training"
        print(f"\n{action} {lookforward_days}-day model ({name}) with lookback windows of {lookbacks} days", flush=True)
        if args.evaluation_only:
            rmse, ranking = _evaluate_saved_model(
                data, model_path, columns, require_purchase_within_days=eligibility_days
            )
        else:
            model_path.parent.mkdir(parents=True, exist_ok=True)
            model, rmse, ranking = _train_and_evaluate_model(
                data,
                lookforward_days,
                model_path.with_suffix(".params.json"),
                columns=columns,
                require_purchase_within_days=eligibility_days,
            )
            print(f"Saving model to {model_path}", flush=True)
            model.save_model(model_path)
        del data
        results.append((lookforward_days, rmse, model_path))
        ranking_records.append(
            {
                "model": name,
                "lookforward_days": lookforward_days,
                "lookforward_unit": "calendar_days",
                "require_purchase_within_days": str(eligibility_days),
                "purchase_eligibility_unit": "calendar_days",
                **ranking.report_row(),
            }
        )
        decile_records.append({"model": name, **ranking.decile_report_row()})

    if args.output_file is None:
        ranking_path = INSIDER_PURCHASE_XGBOOST_RANKING_FILE_PATH
        decile_path = INSIDER_PURCHASE_XGBOOST_DECILES_FILE_PATH
    else:
        ranking_path = args.output_file.with_suffix(".ranking.csv")
        decile_path = args.output_file.with_suffix(".deciles.csv")

    _write_evaluation_csv(ranking_path, ranking_records)
    print(f"Saved ranking evaluation to {ranking_path}", flush=True)
    _write_evaluation_csv(decile_path, decile_records)
    print(f"Saved decile evaluation to {decile_path}", flush=True)

    elapsed = timedelta(seconds=int(monotonic() - started_at))
    print(f"\nHoldout results (total elapsed time {elapsed})", flush=True)
    model_status = "Loaded from" if args.evaluation_only else "Saved to"
    for lookforward_days, rmse, model_path in results:
        print(f"{lookforward_days}-day model | Test RMSE: {rmse:.4f} | {model_status} {model_path}", flush=True)


if __name__ == "__main__":
    main()
