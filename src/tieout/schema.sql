-- Position tables (Aurora PostgreSQL on AWS, PostgreSQL 17 locally).
-- Every row keeps the SEC accession number(s) it was computed from.

CREATE TABLE IF NOT EXISTS positions (
    issuer_cik        text    NOT NULL,
    owner_cik         text    NOT NULL,
    security_title    text    NOT NULL,
    direct_indirect   text    NOT NULL,
    nature            text    NOT NULL,
    filings           integer NOT NULL,
    shares_reported   double precision,
    shares_expected   double precision,
    last_accession    text    NOT NULL,
    last_filing_date  date    NOT NULL,
    open_breaks       integer NOT NULL,
    split_factor      double precision NOT NULL,
    PRIMARY KEY (issuer_cik, owner_cik, security_title, direct_indirect, nature)
);

CREATE TABLE IF NOT EXISTS position_breaks (
    issuer_cik            text NOT NULL,
    owner_cik             text NOT NULL,
    security_title        text NOT NULL,
    direct_indirect       text NOT NULL,
    nature                text NOT NULL,
    accession_number      text NOT NULL,
    prev_accession_number text NOT NULL,
    filing_date           date NOT NULL,
    prev_filing_date      date NOT NULL,
    prev_reported         double precision,
    net                   double precision,
    expected              double precision,
    reported              double precision,
    gap                   double precision,
    status                text NOT NULL CHECK (status IN ('open', 'split')),
    split_factor          double precision
);
CREATE INDEX IF NOT EXISTS position_breaks_issuer ON position_breaks (issuer_cik, status);

CREATE TABLE IF NOT EXISTS split_events (
    issuer_cik  text NOT NULL,
    factor      double precision NOT NULL,
    owners      integer NOT NULL,
    first_after date NOT NULL,
    last_after  date NOT NULL,
    PRIMARY KEY (issuer_cik, factor)
);

CREATE TABLE IF NOT EXISTS amendments (
    original_accession  text NOT NULL,
    amendment_accession text NOT NULL,
    PRIMARY KEY (original_accession, amendment_accession)
);

CREATE TABLE IF NOT EXISTS recon_runs (
    run_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_at     timestamptz NOT NULL DEFAULT now(),
    through    date,
    mode       text NOT NULL,
    positions  integer NOT NULL,
    broken     integer NOT NULL,
    broken_pct numeric(5, 2) NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine_log (
    drop_date  date NOT NULL,
    logged_at  timestamptz NOT NULL DEFAULT now(),
    failures   jsonb NOT NULL,
    PRIMARY KEY (drop_date, logged_at)
);
