"""XGBoost model configurations and their company-day columns."""

from dataclasses import dataclass
from typing import TypedDict

from features.company_day_schema import (
    company_day_feature_fields,
    market_adjusted_return_column,
    raw_return_column,
    validate_day_windows,
)


class ModelConfig(TypedDict):
    lookforward_days: int
    lookback_days: tuple[int, ...]
    require_purchase_within_days: int | None
    use_transaction_date_features: bool


# Model names suffix the saved models and their hyperparameter caches.
MODEL_CONFIGS: dict[str, ModelConfig] = {
    "30d_30_regular": {
        "lookforward_days": 30,
        "lookback_days": (7, 30, 90),
        "require_purchase_within_days": 30,
        "use_transaction_date_features": False,
    },
    "30d_all_regular": {
        "lookforward_days": 30,
        "lookback_days": (7, 30, 90),
        "require_purchase_within_days": None,
        "use_transaction_date_features": False,
    },
    "90d_90_regular": {
        "lookforward_days": 90,
        "lookback_days": (30, 90, 365),
        "require_purchase_within_days": 90,
        "use_transaction_date_features": False,
    },
    "90d_all_regular": {
        "lookforward_days": 90,
        "lookback_days": (30, 90, 365),
        "require_purchase_within_days": None,
        "use_transaction_date_features": False,
    },
    "365d_365_regular": {
        "lookforward_days": 365,
        "lookback_days": (90, 365, 730),
        "require_purchase_within_days": 365,
        "use_transaction_date_features": False,
    },
    "365d_all_regular": {
        "lookforward_days": 365,
        "lookback_days": (90, 365, 730),
        "require_purchase_within_days": None,
        "use_transaction_date_features": False,
    },
    "30d_30_extended": {
        "lookforward_days": 30,
        "lookback_days": (7, 30, 90),
        "require_purchase_within_days": 30,
        "use_transaction_date_features": True,
    },
    "30d_all_extended": {
        "lookforward_days": 30,
        "lookback_days": (7, 30, 90),
        "require_purchase_within_days": None,
        "use_transaction_date_features": True,
    },
    "90d_90_extended": {
        "lookforward_days": 90,
        "lookback_days": (30, 90, 365),
        "require_purchase_within_days": 90,
        "use_transaction_date_features": True,
    },
    "90d_all_extended": {
        "lookforward_days": 90,
        "lookback_days": (30, 90, 365),
        "require_purchase_within_days": None,
        "use_transaction_date_features": True,
    },
    "365d_365_extended": {
        "lookforward_days": 365,
        "lookback_days": (90, 365, 730),
        "require_purchase_within_days": 365,
        "use_transaction_date_features": True,
    },
    "365d_all_extended": {
        "lookforward_days": 365,
        "lookback_days": (90, 365, 730),
        "require_purchase_within_days": None,
        "use_transaction_date_features": True,
    },
}


@dataclass(frozen=True)
class ModelColumns:
    feature_columns: tuple[str, ...]
    target_column: str
    raw_return_column: str

    @property
    def read_columns(self) -> list[str]:
        """Return the company-day columns required for training and holdout evaluation."""
        return ["date", "cik", *self.feature_columns, self.target_column, self.raw_return_column]


def resolve_model_columns(config: ModelConfig) -> ModelColumns:
    """Select the ordered predictors and return columns for a model configuration."""
    lookback_days = config["lookback_days"]
    validate_day_windows(lookback_days, "lookback_days")
    fields = company_day_feature_fields(
        lookback_days, use_transaction_date_features=config["use_transaction_date_features"]
    )
    lookforward_days = config["lookforward_days"]
    return ModelColumns(
        feature_columns=tuple(field.name for field in fields),
        target_column=market_adjusted_return_column(lookforward_days),
        raw_return_column=raw_return_column(lookforward_days),
    )
