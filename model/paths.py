from pathlib import Path

from common.paths import DERIVED_DATA_DIR

INSIDER_PURCHASE_XGBOOST_RANKING_FILE_PATH = DERIVED_DATA_DIR / "insider_purchase_xgboost_ranking.csv"
INSIDER_PURCHASE_XGBOOST_DECILES_FILE_PATH = DERIVED_DATA_DIR / "insider_purchase_xgboost_deciles.csv"


def insider_purchase_xgboost_file_path(days: int | str) -> Path:
    """Return the artifact path for a horizon or a named model configuration."""
    name = days if isinstance(days, str) else f"{days}d"
    return DERIVED_DATA_DIR / f"insider_purchase_xgboost_{name}.ubj"
