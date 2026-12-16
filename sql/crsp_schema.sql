DROP SCHEMA IF EXISTS crsp CASCADE;
CREATE SCHEMA crsp;

CREATE TABLE crsp.sec_ciks (
    cik BIGINT PRIMARY KEY
);

CREATE TABLE crsp.cik_to_cusip (
    id          INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    validated   SMALLINT,
    cik         BIGINT NOT NULL,
    coname      TEXT,
    cusip_full  VARCHAR(9),
    cusip       VARCHAR(8),
    -- start date
    cikdate1    DATE,
    -- end date
    cikdate2    DATE,
    tmatch      INTEGER,
    issuer      TEXT,
    issue       TEXT,
    issue_check VARCHAR(1)
);

CREATE INDEX idx_cik_to_cusip_cik ON crsp.cik_to_cusip (cik);
CREATE INDEX idx_cik_to_cusip_cusip ON crsp.cik_to_cusip (cusip);
CREATE INDEX idx_cik_to_cusip_cusip_full ON crsp.cik_to_cusip (cusip_full);
CREATE INDEX idx_cik_to_cusip_validated ON crsp.cik_to_cusip (validated);

CREATE TABLE crsp.crsp_names (
    id                  INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    permno              INTEGER NOT NULL,
    hdrprimaryexch      VARCHAR(1),
    nasdissuno          INTEGER,
    hdrsiccd            SMALLINT,
    permco              INTEGER,
    secinfostartdt      DATE,
    secinfoenddt        DATE,
    securitybegdt       DATE,
    securityenddt       DATE,
    cusip               VARCHAR(8),
    ticker              VARCHAR(5),
    issuernm            TEXT,
    shareclass          VARCHAR(1),
    usincflg            VARCHAR(1),
    issuertype          VARCHAR(4),
    securitytype        VARCHAR(4),
    securitysubtype     VARCHAR(3),
    sharetype           VARCHAR(2),
    securityactiveflg   VARCHAR(1),
    siccd               SMALLINT,
    primaryexch         VARCHAR(1),
    tradingsymbol       VARCHAR(7),
    naics               INTEGER,
    tradingstatusflg    VARCHAR(1)
);

CREATE INDEX idx_crsp_names_permno ON crsp.crsp_names (permno);
CREATE INDEX idx_crsp_names_cusip ON crsp.crsp_names (cusip);

CREATE TABLE crsp.crsp_daily_history (
    id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    permno              INTEGER NOT NULL,
    secinfostartdt      DATE,
    secinfoenddt        DATE,
    securitybegdt       DATE,
    securityenddt       DATE,
    securityhdrflg      VARCHAR(1),
    hdrcusip            VARCHAR(8),
    hdrcusip9           VARCHAR(9),
    cusip               VARCHAR(8),
    cusip9              VARCHAR(9),
    primaryexch         VARCHAR(1),
    conditionaltype     VARCHAR(3),
    exchangetier        VARCHAR(3),
    tradingstatusflg    VARCHAR(1),
    securitynm          TEXT,
    shareclass          VARCHAR(1),
    usincflg            VARCHAR(1),
    issuertype          VARCHAR(4),
    securitytype        VARCHAR(4),
    securitysubtype     VARCHAR(3),
    sharetype           VARCHAR(3),
    securityactiveflg   VARCHAR(1),
    delactiontype       VARCHAR(3),
    delstatustype       VARCHAR(4),
    delreasontype       VARCHAR(5),
    delpaymenttype      VARCHAR(4),
    ticker              VARCHAR(5),
    tradingsymbol       VARCHAR(7),
    permco              INTEGER,
    siccd               SMALLINT,
    naics               INTEGER,
    icbindustry         VARCHAR(7),
    nasdcompno          INTEGER,
    nasdissuno          INTEGER,
    issuernm            TEXT,
    yyyymmdd            INTEGER,
    dlycaldt            DATE NOT NULL,
    dlydelflg           VARCHAR(1),
    dlyprc              NUMERIC,
    dlyprcflg           VARCHAR(2),
    dlycap              NUMERIC,
    dlycapflg           VARCHAR(2),
    dlyprevprc          NUMERIC,
    dlyprevprcflg       VARCHAR(2),
    dlyprevdt           DATE,
    dlyprevcap          NUMERIC,
    dlyprevcapflg       VARCHAR(2),
    dlyret              NUMERIC,
    dlyretx             NUMERIC,
    dlyreti             NUMERIC,
    dlyretmissflg       VARCHAR(2),
    dlyretdurflg        VARCHAR(2),
    dlyorddivamt        NUMERIC,
    dlynonorddivamt     NUMERIC,
    dlyfacprc           NUMERIC,
    dlydistretflg       VARCHAR(2),
    dlyvol              BIGINT,
    dlyclose            NUMERIC,
    dlylow              NUMERIC,
    dlyhigh             NUMERIC,
    dlybid              NUMERIC,
    dlyask              NUMERIC,
    dlyopen             NUMERIC,
    dlynumtrd           BIGINT,
    dlymmcnt            INTEGER,
    dlyprcvol           NUMERIC,
    shrstartdt          DATE,
    shrenddt            DATE,
    shrout              BIGINT,
    shrsource           VARCHAR(3),
    shrfactype          VARCHAR(2),
    shradrflg           VARCHAR(1),
    dlycumfacpr         NUMERIC,
    dlycumfacshr        NUMERIC,
    disexdt             DATE,
    disseqnbr           INTEGER,
    disordinaryflg      VARCHAR(1),
    distype             VARCHAR(4),
    disfreqtype         VARCHAR(3),
    dispaymenttype      VARCHAR(4),
    disdetailtype       VARCHAR(7),
    distaxtype          VARCHAR(3),
    disorigcurtype      VARCHAR(3),
    disdivamt           NUMERIC,
    disfacpr            NUMERIC,
    disfacshr           NUMERIC,
    disdeclaredt        DATE,
    disrecorddt         DATE,
    dispaydt            DATE,
    dispermno           INTEGER,
    dispermco           INTEGER,
    vwretd              NUMERIC,
    vwretx              NUMERIC,
    ewretd              NUMERIC,
    ewretx              NUMERIC,
    sprtrn              NUMERIC
);

CREATE INDEX idx_crsp_daily_history_permno_dlycaldt
    ON crsp.crsp_daily_history (permno, dlycaldt);

-- The market-session aggregate reads dates and market returns across all securities.
CREATE INDEX idx_crsp_daily_history_dlycaldt
    ON crsp.crsp_daily_history (dlycaldt) INCLUDE (vwretd);

-- Security-day links look up eligible common equities by CUSIP and date.
CREATE INDEX idx_crsp_daily_history_common_equity_cusip_dlycaldt
    ON crsp.crsp_daily_history (cusip, dlycaldt) INCLUDE (permno, permco)
    WHERE securitytype = 'EQTY' AND securitysubtype = 'COM' AND permco IS NOT NULL;

CREATE TABLE crsp.crsp_delistings (
    id                  INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delactiontype       VARCHAR(3),
    permno              INTEGER NOT NULL,
    delistingdt         DATE NOT NULL,
    primaryexch         VARCHAR(1),
    nasdissuno          INTEGER,
    siccd               SMALLINT,
    deldtprc            NUMERIC,
    deldtprcflg         VARCHAR(2),
    delstatustype       VARCHAR(4),
    delreasontype       VARCHAR(5),
    delpaymenttype      VARCHAR(4),
    delpermno           INTEGER,
    delpermco           INTEGER,
    delret              NUMERIC,
    delretmisstype      VARCHAR(2),
    delnextdt           DATE,
    delnextprc          NUMERIC,
    delnextprcflg       VARCHAR(2),
    delamtdt            DATE,
    deldivamt           NUMERIC,
    deldistype          VARCHAR(2),
    deldlydt            DATE
);

CREATE INDEX idx_crsp_delistings_permno_delistingdt
    ON crsp.crsp_delistings (permno, delistingdt);
