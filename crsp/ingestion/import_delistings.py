from common.database import Database
from crsp.crsp_models import CrspDelistings
from crsp.crsp_paths import CRSP_DELISTINGS_FILE_PATH
from crsp.ingestion.csv_import import replace_crsp_table_from_csv


# Download Delisting Information from
# https://wrds-www.wharton.upenn.edu/pages/get-data/center-research-security-prices-crsp/annual-update/stock-version-2/delisting-information/
# Search the entire database for Delisting Date from January 2006 through December 2025.
# Export as CSV with YYYY-MM-DD dates and save to data/crsp/downloads/crsp_delistings.csv.
def import_delistings_to_sql(conn, file_path):
    replace_crsp_table_from_csv(conn, CrspDelistings.__table__, file_path)


def main():
    conn = Database()
    try:
        import_delistings_to_sql(conn, CRSP_DELISTINGS_FILE_PATH)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
