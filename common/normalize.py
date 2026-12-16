from datetime import date, datetime

import pandas as pd


def none_if_na(value):
    return None if pd.isna(value) else value


def as_int(value):
    value = none_if_na(value)
    if value is None:
        return None
    return int(value)


def as_str(value):
    value = none_if_na(value)
    if value is None:
        return None
    return str(value)


def as_date(value):
    value = none_if_na(value)
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return pd.to_datetime(value).date()
