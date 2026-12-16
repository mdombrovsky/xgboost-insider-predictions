import pandas as pd

from common.database import Database
from common.normalize import as_int
from crsp.crsp_models import SecCik
from crsp.crsp_paths import SEC_CIK_FILE_PATH


# Generate the input file by running this psql command from the repository root:
# \copy (SELECT DISTINCT company_cik FROM market_data.sec_filings ORDER BY company_cik) TO 'data/crsp/inputs/sec_ciks.txt'
def import_sec_ciks_to_sql(conn, file_path):
    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    df = pd.read_csv(file_path, header=None, names=["cik"], dtype={"cik": "string"})
    ciks = [as_int(row.cik) for row in df.itertuples(index=False)]
    unique_ciks = dict.fromkeys(ciks)
    records_to_add = [SecCik(cik=cik) for cik in unique_ciks]

    with conn.session_scope() as session:
        # clear existing records
        session.query(SecCik).delete()
        session.add_all(records_to_add)


def main():
    conn = Database()
    try:
        import_sec_ciks_to_sql(conn, SEC_CIK_FILE_PATH)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
