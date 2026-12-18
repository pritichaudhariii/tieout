-- Form 4/A filings and the Form 4 each one amends (same issuer and owner, filed on DATE_OF_ORIG_SUB).
SELECT a.accession_number AS amendment, a.filing_date AS amended_on,
       o.accession_number AS original, o.filing_date AS original_filed_on, a.issuer_name
FROM insider.submissions a
JOIN insider.reporting_owners ao ON ao.accession_number = a.accession_number
JOIN insider.submissions o
  ON o.issuer_cik = a.issuer_cik AND o.filing_date = a.date_of_orig_sub AND o.document_type = '4'
JOIN insider.reporting_owners oo
  ON oo.accession_number = o.accession_number AND oo.owner_cik = ao.owner_cik
WHERE a.document_type = '4/A'
ORDER BY a.filing_date DESC
LIMIT 100
