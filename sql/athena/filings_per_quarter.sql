-- Filings and transaction rows per filing quarter and form type (one Iceberg partition per quarter).
SELECT s.filing_quarter, s.document_type,
       count(DISTINCT s.accession_number) AS filings,
       count(t.trans_sk) AS transaction_rows
FROM insider.submissions s
LEFT JOIN insider.nonderiv_transactions t ON t.accession_number = s.accession_number
GROUP BY s.filing_quarter, s.document_type
ORDER BY s.filing_quarter, s.document_type
