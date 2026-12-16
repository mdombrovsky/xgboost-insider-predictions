from common.database import Database
from crsp.crsp_models import CrspDailyHistory
from crsp.crsp_paths import CRSP_DAILY_HISTORY_FILE_PATH
from crsp.ingestion.csv_import import replace_crsp_table_from_csv


def import_daily_history_to_sql(conn, file_path):
    replace_crsp_table_from_csv(conn, CrspDailyHistory.__table__, file_path)


def main():
    conn = Database()
    try:
        import_daily_history_to_sql(conn, CRSP_DAILY_HISTORY_FILE_PATH)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
