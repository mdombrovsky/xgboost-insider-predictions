CREATE SCHEMA IF NOT EXISTS sec;
CREATE SCHEMA IF NOT EXISTS extensions;

----
-- EXTENSIONS SECTION START
----

-- A rebuild must remove any previous installation first: WITH SCHEMA does not
-- relocate an extension that already exists in another schema.
-- Needed for case insensitive text search.
CREATE EXTENSION citext
WITH
    SCHEMA extensions;

-- Trigram search
-- TODO investigate if we need this anymore (replaces with tsvector search)
CREATE EXTENSION pg_trgm
WITH
    SCHEMA extensions;

----
-- EXTENSIONS SECTION END

-- filings from SEC EDGAR
CREATE TABLE
    sec.sec_filings (
        id INTEGER PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
        accession_number VARCHAR UNIQUE NOT NULL,
        filing_date DATE NOT NULL,
        -- filings that come from live feed have this column, historical filings will set this value to 12 am of the filing date, so we can order by this column without coalescing nulls
        acceptance_datetime TIMESTAMPTZ NOT NULL,
        -- bulk filings use an estimated midnight acceptance time; single-filing ingestion records the exact SEC acceptance time
        acceptance_datetime_is_estimated BOOLEAN NOT NULL,
        -- company data is not normalized due to multiple tickers per CIK and simplicity
        -- cik is stored as string to preserve leading zeros
        company_cik VARCHAR NOT NULL,
        company_cik_bigint BIGINT GENERATED ALWAYS AS (company_cik::BIGINT) STORED,
        company_ticker extensions.citext NULL,
        company_name extensions.citext NULL,
        -- owner data is not normalized due to simplicity
        -- minority of filings have mutliple owners
        owner_count INTEGER NOT NULL,
        -- can get programmatically 2023 q1 onward
        is_10b5_1 BOOLEAN NULL,
        document_type VARCHAR(10) NOT NULL,
        -- file_name from inside the SEC txt filing, should end with .xml
        file_name VARCHAR NULL,
        -- calculate filing level share delta
        -- euler ciruit or path exist
        shares_reconciliation_success BOOLEAN NOT NULL,
        inferred_before_shares NUMERIC(20,6) NULL,
        inferred_after_shares NUMERIC(20,6) NULL,
        inferred_shares_percent_delta DOUBLE PRECISION NOT NULL,
        net_shares NUMERIC(20,6) NOT NULL,
        gross_shares NUMERIC(20,6) NOT NULL,
        net_value NUMERIC(24,6) NOT NULL,
        gross_value NUMERIC(24,6) NOT NULL,
        has_mixed_trades BOOLEAN GENERATED ALWAYS AS (
            gross_shares <> abs(net_shares)
        ) STORED NOT NULL,
        -- calculate via federal business days
        filing_business_day_delay INTEGER NULL,
        non_derivative_transaction_count INTEGER NOT NULL DEFAULT 0,
        CONSTRAINT sec_filings_owner_count_positive CHECK (owner_count >= 1)
    );

-- non derivative transactions for filings
CREATE TABLE
    sec.non_derivative_transactions (
        id INTEGER PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
        transaction_price_per_share NUMERIC(20,6) NOT NULL,
        transaction_shares NUMERIC(20,6) NOT NULL,
        transaction_acquired_disposed_code VARCHAR(1) NOT NULL,
        transaction_code VARCHAR(1) NOT NULL,
        transaction_date DATE NOT NULL,
        shares_owned_following_transaction NUMERIC(20,6) NOT NULL,
        shares_owned_before_transaction NUMERIC(20,6) GENERATED ALWAYS AS (
            CASE
                WHEN transaction_acquired_disposed_code = 'A' THEN shares_owned_following_transaction - transaction_shares
                ELSE shares_owned_following_transaction + transaction_shares
            END
        ) STORED NOT NULL,
        are_amounts_invalid BOOLEAN NOT NULL,
        is_transaction_date_corrected BOOLEAN NOT NULL DEFAULT FALSE,
        transaction_value NUMERIC(24,6) GENERATED ALWAYS AS (
            (transaction_price_per_share * transaction_shares)
        ) STORED NOT NULL,
        sec_filing_id INTEGER NOT NULL,
        CONSTRAINT ndt_acquired_disposed_code_valid CHECK (
            transaction_acquired_disposed_code IN ('A', 'D')
        ),
        FOREIGN KEY (sec_filing_id) REFERENCES sec.sec_filings (id) ON DELETE CASCADE
    );

CREATE TABLE
    sec.filing_report_owners (
        id INTEGER PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
        owner_cik VARCHAR NOT NULL,
        owner_name extensions.citext NULL,
        owner_name_tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector ('simple', owner_name)) STORED,
        is_owner_director BOOLEAN NOT NULL,
        is_owner_officer BOOLEAN NOT NULL,
        is_owner_ten_percent_owner BOOLEAN NOT NULL,
        is_owner_other BOOLEAN NOT NULL,
        owner_officer_title extensions.citext NULL,
        -- sometimes contains useful title such as "Chairman of the Board", mostly useless "See remarks below"
        owner_other_text extensions.citext NULL,
        sec_filing_id INTEGER NOT NULL,
        CONSTRAINT uq_filing_report_owners_sec_filing_id_owner_cik UNIQUE (sec_filing_id, owner_cik),
        FOREIGN KEY (sec_filing_id) REFERENCES sec.sec_filings (id) ON DELETE CASCADE
    );

----
-- INDEXES SECTION START
----

-- new bigint index
CREATE INDEX idx_sec_filings_company_cik_bigint on sec.sec_filings (company_cik_bigint);

-- TABLE sec.sec_filings
-- sort for recent filings
CREATE INDEX idx_sec_filings_acceptance_filing_id_desc ON sec.sec_filings USING btree (
    acceptance_datetime DESC,
    filing_date DESC,
    id DESC
);

-- TODO investigate if we need/use trigram
CREATE INDEX idx_sec_filings_company_name_trgm ON sec.sec_filings USING gin (company_name extensions.gin_trgm_ops);

CREATE INDEX idx_sec_filings_company_ticker_trgm ON sec.sec_filings USING gin (company_ticker extensions.gin_trgm_ops);

CREATE INDEX idx_sec_filings_owner_name_trgm ON sec.filing_report_owners USING gin (owner_name extensions.gin_trgm_ops);

-- allow flexible name matching (separated by space)
CREATE INDEX idx_filing_report_owners_name_tsv ON sec.filing_report_owners USING gin (owner_name_tsv);


-- not used yet
CREATE INDEX idx_filing_report_owners_owner_officer_title_btree ON sec.filing_report_owners USING btree (owner_officer_title);

-- not used yet
CREATE INDEX idx_filing_report_owners_owner_officer_title_trgm ON sec.filing_report_owners USING gin (owner_officer_title extensions.gin_trgm_ops);

-- not used yet
CREATE INDEX idx_filing_report_owners_owner_other_text_trgm ON sec.filing_report_owners USING gin (owner_other_text extensions.gin_trgm_ops);

CREATE INDEX idx_sec_filings_acceptance_datetime ON sec.sec_filings USING btree (acceptance_datetime);

CREATE INDEX idx_sec_filings_acceptance_datetime_is_estimated ON sec.sec_filings USING btree (acceptance_datetime_is_estimated);

CREATE UNIQUE INDEX idx_sec_filings_accession_number ON sec.sec_filings USING btree (accession_number);

CREATE INDEX idx_sec_filings_company_cik ON sec.sec_filings USING btree (company_cik);

CREATE INDEX idx_sec_filings_company_name ON sec.sec_filings USING btree (company_name);

CREATE INDEX idx_sec_filings_company_ticker ON sec.sec_filings USING btree (company_ticker);

CREATE INDEX idx_sec_filings_document_type ON sec.sec_filings USING btree (document_type);

CREATE INDEX idx_sec_filings_filing_date ON sec.sec_filings USING btree (filing_date);

-- The feature export reads original Form 4 filings by date.
CREATE INDEX idx_sec_filings_form4_filing_date
    ON sec.sec_filings (filing_date) INCLUDE (id, company_cik_bigint, owner_count)
    WHERE document_type = '4';

CREATE INDEX idx_sec_filings_is_10b5_1 ON sec.sec_filings USING btree (is_10b5_1);

CREATE INDEX idx_sec_filings_owner_count ON sec.sec_filings USING btree (owner_count);

CREATE INDEX idx_sec_filings_shares_reconciliation_success ON sec.sec_filings USING btree (shares_reconciliation_success);

CREATE INDEX idx_sec_filings_net_shares ON sec.sec_filings USING btree (net_shares);

CREATE INDEX idx_sec_filings_gross_shares ON sec.sec_filings USING btree (gross_shares);

CREATE INDEX idx_sec_filings_gross_value ON sec.sec_filings USING btree (gross_value);

CREATE INDEX idx_sec_filings_net_value ON sec.sec_filings USING btree (net_value);

CREATE INDEX idx_sec_filings_has_mixed_trades ON sec.sec_filings USING btree (has_mixed_trades);

CREATE INDEX idx_sec_filings_inferred_shares_percent_delta ON sec.sec_filings USING btree (inferred_shares_percent_delta);

CREATE INDEX idx_sec_filings_inferred_before_shares ON sec.sec_filings USING btree (inferred_before_shares);

CREATE INDEX idx_sec_filings_inferred_after_shares ON sec.sec_filings USING btree (inferred_after_shares);

CREATE INDEX idx_sec_filings_non_derivative_transaction_count ON sec.sec_filings USING btree (non_derivative_transaction_count);

CREATE INDEX idx_sec_filings_filing_business_day_delay ON sec.sec_filings USING btree (filing_business_day_delay);

-- TABLE sec.non_derivative_transactions
CREATE INDEX idx_ndt_are_amounts_invalid ON sec.non_derivative_transactions USING btree (are_amounts_invalid);

CREATE INDEX idx_ndt_is_transaction_date_corrected ON sec.non_derivative_transactions USING btree (is_transaction_date_corrected);

CREATE INDEX idx_ndt_sec_filing_id ON sec.non_derivative_transactions USING btree (sec_filing_id);

CREATE INDEX idx_ndt_transaction_acquired_disposed ON sec.non_derivative_transactions USING btree (transaction_acquired_disposed_code);

CREATE INDEX idx_ndt_transaction_code ON sec.non_derivative_transactions USING btree (transaction_code);

CREATE INDEX idx_ndt_transaction_date ON sec.non_derivative_transactions USING btree (transaction_date);

-- Cover valid acquired purchases joined to their filing and filtered by transaction date.
CREATE INDEX idx_ndt_valid_purchase_filing_id_transaction_date
    ON sec.non_derivative_transactions (sec_filing_id, transaction_date)
    INCLUDE (id, transaction_shares, transaction_price_per_share, transaction_value)
    WHERE transaction_code = 'P' AND transaction_acquired_disposed_code = 'A' AND NOT are_amounts_invalid;

CREATE INDEX idx_ndt_transaction_value ON sec.non_derivative_transactions USING btree (transaction_value);

-- TABLE sec.filing_report_owners
CREATE INDEX idx_filing_report_owners_sec_filing_id ON sec.filing_report_owners USING btree (sec_filing_id);

CREATE INDEX idx_filing_report_owners_is_owner_director ON sec.filing_report_owners USING btree (is_owner_director);

CREATE INDEX idx_filing_report_owners_is_owner_officer ON sec.filing_report_owners USING btree (is_owner_officer);

CREATE INDEX idx_filing_report_owners_is_owner_other ON sec.filing_report_owners USING btree (is_owner_other);

CREATE INDEX idx_filing_report_owners_is_owner_ten_percent_owner ON sec.filing_report_owners USING btree (is_owner_ten_percent_owner);

CREATE INDEX idx_filing_report_owners_owner_cik ON sec.filing_report_owners USING btree (owner_cik);

CREATE INDEX idx_filing_report_owners_owner_name ON sec.filing_report_owners USING btree (owner_name);
