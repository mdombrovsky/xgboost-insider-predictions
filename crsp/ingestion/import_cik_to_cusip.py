import pandas as pd

from common.database import Database
from common.normalize import as_date, as_int, as_str
from crsp.crsp_models import CikToCusip
from crsp.crsp_paths import CIK_TO_CUSIP_FILE_PATH

DATE_COLUMNS = ("cikdate1", "cikdate2")


def normalize_issue_check(value):
    raw_value = value
    value = as_str(value)
    if value is None:
        return None

    value = value.strip()
    if not value:
        return None

    # WRDS exports this as float-like text (e.g. "8.0") for a single check digit.
    if value.endswith(".0") and value[:-2].isdigit():
        value = value[:-2]

    if len(value) != 1:
        raise ValueError(f"Unexpected issue_check value: {raw_value!r} normalized to {value!r}")

    return value


# Download all columns from https://wrds-www.wharton.upenn.edu/pages/get-data/wrds-sec-analytics-suite/wrds-sec-linking-tables/cik-cusip-link-table/
# Save the WRDS download to data/crsp/downloads/cik_to_cusip.csv
def import_cik_to_cusip_to_sql(conn, file_path):
    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    df = pd.read_csv(
        file_path,
        dtype={"cusip_full": "string", "cusip": "string", "issue_check": "string"},
        parse_dates=list(DATE_COLUMNS),
        date_format="%Y-%m-%d",
    )
    with conn.session_scope() as session:
        # clear existing records
        session.query(CikToCusip).delete()
        records_to_add = []
        for row in df.itertuples(index=False):
            cik_to_cusip = CikToCusip(
                validated=as_int(row.validated),
                cik=as_int(row.cik),
                coname=as_str(row.coname),
                cusip_full=as_str(row.cusip_full),
                cusip=as_str(row.cusip),
                cikdate1=as_date(row.cikdate1),
                cikdate2=as_date(row.cikdate2),
                tmatch=as_int(row.tmatch),
                issuer=as_str(row.issuer),
                issue=as_str(row.issue),
                issue_check=normalize_issue_check(row.issue_check),
            )
            records_to_add.append(cik_to_cusip)
        session.add_all(records_to_add)


def main():
    conn = Database()
    try:
        import_cik_to_cusip_to_sql(conn, CIK_TO_CUSIP_FILE_PATH)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
