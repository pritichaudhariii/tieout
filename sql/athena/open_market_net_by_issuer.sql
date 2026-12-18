-- Net open-market insider buying (P) minus selling (S) per issuer and quarter, in shares and dollars.
SELECT s.filing_quarter, s.issuer_symbol, s.issuer_name,
       sum(CASE WHEN t.trans_code = 'P' THEN t.shares ELSE -t.shares END) AS net_shares,
       sum(CASE WHEN t.trans_code = 'P' THEN 1 ELSE -1 END * t.shares * t.price) AS net_dollars,
       count(DISTINCT s.accession_number) AS filings
FROM insider.nonderiv_transactions t
JOIN insider.submissions s ON s.accession_number = t.accession_number
WHERE t.trans_code IN ('P', 'S') AND s.document_type = '4' AND t.price IS NOT NULL
GROUP BY s.filing_quarter, s.issuer_symbol, s.issuer_name
ORDER BY abs(sum(CASE WHEN t.trans_code = 'P' THEN 1 ELSE -1 END * t.shares * t.price)) DESC
LIMIT 25
