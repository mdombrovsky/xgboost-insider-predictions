# XGBoost Insider Prediction

An exploratory machine learning project meant to investigate the predictive power of SEC Form 4 insider purchases over 30-day, 90-day, and 365-day return horizons using XGBoost.

## Prerequisites

- Python 3.13
- PostgreSQL 17.12
- Historical SEC Form 4 data
- WRDS/CRSP data access

## Install Python dependencies

```bash
pip install -r requirements.txt
```

## Create the PostgreSQL database

SEC and CRSP use separate schemas in `p680`. By default, the PostgreSQL commands and Python scripts use your operating-system username as the PostgreSQL role. If your role has a different name, run `export PGUSER=your_postgres_role` before running the commands below.

```bash
createdb p680 && \
  psql --dbname=p680 --no-psqlrc --set=ON_ERROR_STOP=1 --single-transaction \
    --file=sql/sec_schema.sql \
    --file=sql/crsp_schema.sql
```

## Import SEC data

```bash
psql --dbname=p680 \
  --no-psqlrc \
  --set=ON_ERROR_STOP=1 \
  --single-transaction \
  --file=./sec_tables_import.sql
```

The SEC data was obtained from a prior project whose ingestion code is private. Due to its large size, `sec_tables_import.sql` data file is not included in this repository but can be provided for research purposes upon request.

Alternatively, the SEC filings can be independently ingested into the SEC database schema.

## Import CRSP data

After importing SEC data, run these commands from the repository root. Export WRDS downloads as CSV with `YYYY-MM-DD` dates.

Keep the original column headers in every WRDS CSV. If an ingestion step fails, check whether WRDS changed any column names the scripts expect.

1. Create the input and download directories, then copy the distinct issuer CIKs from `sec.sec_filings` into `crsp.sec_ciks`.

   ```bash
   mkdir -p data/crsp/inputs data/crsp/downloads
   psql --dbname=p680 --no-psqlrc --set=ON_ERROR_STOP=1 \
     --command="\copy (SELECT DISTINCT company_cik_bigint FROM sec.sec_filings ORDER BY company_cik_bigint) TO 'data/crsp/inputs/sec_ciks.txt'"
   python -m crsp.ingestion.import_sec_ciks
   ```

2. Download the CIK–CUSIP links and historical security names.
   - Export all columns from the [WRDS CIK–CUSIP Link Table](https://wrds-www.wharton.upenn.edu/pages/get-data/wrds-sec-analytics-suite/wrds-sec-linking-tables/cik-cusip-link-table/) to `data/crsp/downloads/cik_to_cusip.csv`.
   - On the [WRDS CRSP Stock Version 2 Names page](https://wrds-www.wharton.upenn.edu/pages/get-data/center-research-security-prices-crsp/annual-update/stock-version-2/names/), choose **Search the entire database** with no identifier filter, select all columns, and save `StkSecurityInfoHist` to `data/crsp/downloads/crsp_names.csv`.

3. Import both files and generate `data/crsp/inputs/permnos.txt` by matching historical CUSIPs.

   ```bash
   python -m crsp.ingestion.import_cik_to_cusip
   python -m crsp.ingestion.create_permno_list
   ```

4. Download daily stock history and delistings for January 2006 through December 2025.
   - On the [WRDS CRSP Daily Stock File page](https://wrds-www.wharton.upenn.edu/pages/get-data/center-research-security-prices-crsp/annual-update/stock-version-2/daily-stock-file/), choose **PERMNO**, upload `data/crsp/inputs/permnos.txt`, select all columns, and save the daily history to `data/crsp/downloads/crsp_daily_history.csv`.
   - On the [WRDS CRSP Delisting Information page](https://wrds-www.wharton.upenn.edu/pages/get-data/center-research-security-prices-crsp/annual-update/stock-version-2/delisting-information/), choose **Search the entire database**, filter by **Delisting Date**, select all columns, and save the results to `data/crsp/downloads/crsp_delistings.csv`.

5. Import the daily history and delistings.

   ```bash
   python -m crsp.ingestion.import_daily_history
   python -m crsp.ingestion.import_delistings
   ```

## Generate features

```bash
python -m crsp.features.insider_purchase_company_day
```

## Train and evaluate

```bash
python -m model.train_xgboost
```

The resulting models and CSV files are saved in `data/derived/`.
