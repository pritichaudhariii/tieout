-- Every stored row of one filing, with the nightly drop it arrived in. Replace the accession number.
SELECT s.accession_number, s.document_type, s.filing_date, s.issuer_name, o.owner_name,
       t.trans_sk, t.security_title, t.trans_date, t.trans_code, t.acq_disp, t.shares,
       t.shares_after, t.direct_indirect, t.landed_drop
FROM insider.submissions s
JOIN insider.reporting_owners o ON o.accession_number = s.accession_number
JOIN insider.nonderiv_transactions t ON t.accession_number = s.accession_number
WHERE s.accession_number = '0001127602-24-022081'
ORDER BY t.trans_sk
