from common.paths import DATA_DIR

CRSP_DIR = DATA_DIR / "crsp"
CRSP_INPUTS_DIR = CRSP_DIR / "inputs"
CRSP_DOWNLOADS_DIR = CRSP_DIR / "downloads"

# input files
SEC_CIK_FILE_PATH = CRSP_INPUTS_DIR / "sec_ciks.txt"
PERMNO_FILE_PATH = CRSP_INPUTS_DIR / "permnos.txt"

# downloaded files
CRSP_NAMES_FILE_PATH = CRSP_DOWNLOADS_DIR / "crsp_names.csv"
CIK_TO_CUSIP_FILE_PATH = CRSP_DOWNLOADS_DIR / "cik_to_cusip.csv"
CRSP_DAILY_HISTORY_FILE_PATH = CRSP_DOWNLOADS_DIR / "crsp_daily_history.csv"
CRSP_DELISTINGS_FILE_PATH = CRSP_DOWNLOADS_DIR / "crsp_delistings.csv"
