import pandas as pd

from common.database import Database
from common.normalize import as_date, as_int, as_str
from crsp.crsp_models import CikToCusip, CrspName
from crsp.crsp_paths import CRSP_NAMES_FILE_PATH, PERMNO_FILE_PATH

DATE_COLUMNS = (
    "secinfostartdt",
    "secinfoenddt",
    "securitybegdt",
    "securityenddt",
)


# Download the complete StkSecurityInfoHist table from
# https://wrds-www.wharton.upenn.edu/pages/get-data/center-research-security-prices-crsp/annual-update/stock-version-2/names/
# Select "Search the entire database" with no identifier filter;
# do not select "Header CUSIP" or "Full Header CUSIP".
# Select all available columns and save the WRDS download to
# data/crsp/downloads/crsp_names.csv
def import_crsp_names_to_sql(conn, file_path):
    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    df = pd.read_csv(
        file_path,
        dtype={"cusip": "string"},
        parse_dates=list(DATE_COLUMNS),
        date_format="%Y-%m-%d",
    )
    with conn.session_scope() as session:
        # clear existing records
        session.query(CrspName).delete()
        records_to_add = []
        for row in df.itertuples(index=False):
            crsp_name = CrspName(
                permno=as_int(row.permno),
                hdrprimaryexch=as_str(row.hdrprimaryexch),
                nasdissuno=as_int(row.nasdissuno),
                hdrsiccd=as_int(row.hdrsiccd),
                permco=as_int(row.permco),
                secinfostartdt=as_date(row.secinfostartdt),
                secinfoenddt=as_date(row.secinfoenddt),
                securitybegdt=as_date(row.securitybegdt),
                securityenddt=as_date(row.securityenddt),
                cusip=as_str(row.cusip),
                ticker=as_str(row.ticker),
                issuernm=as_str(row.issuernm),
                shareclass=as_str(row.shareclass),
                usincflg=as_str(row.usincflg),
                issuertype=as_str(row.issuertype),
                securitytype=as_str(row.securitytype),
                securitysubtype=as_str(row.securitysubtype),
                sharetype=as_str(row.sharetype),
                securityactiveflg=as_str(row.securityactiveflg),
                siccd=as_int(row.siccd),
                primaryexch=as_str(row.primaryexch),
                tradingsymbol=as_str(row.tradingsymbol),
                naics=as_int(row.naics),
                tradingstatusflg=as_str(row.tradingstatusflg),
            )
            records_to_add.append(crsp_name)
        session.add_all(records_to_add)


# This creates data/crsp/inputs/permnos.txt by matching the SEC link table's
# historical CUSIP to StkSecurityInfoHist.CUSIP. Pass this file into
# https://wrds-www.wharton.upenn.edu/pages/get-data/center-research-security-prices-crsp/annual-update/stock-version-2/daily-stock-file/
# using the "PERMNO" option. Select all available columns and save the WRDS
# download to data/crsp/downloads/crsp_daily_history.csv
def create_permno_txt(conn, file_path):
    if file_path.exists():
        file_path.unlink()

    with conn.session_scope() as session:
        permnos = (
            session.query(CrspName.permno)
            .join(CikToCusip, CikToCusip.cusip == CrspName.cusip)
            .distinct()
            .order_by(CrspName.permno)
            .all()
        )
        permnos = [p[0] for p in permnos if p[0] is not None]
        with open(file_path, "w") as f:
            for permno in permnos:
                f.write(f"{permno}\n")


def main():
    conn = Database()
    try:
        import_crsp_names_to_sql(conn, CRSP_NAMES_FILE_PATH)
        create_permno_txt(conn, PERMNO_FILE_PATH)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
