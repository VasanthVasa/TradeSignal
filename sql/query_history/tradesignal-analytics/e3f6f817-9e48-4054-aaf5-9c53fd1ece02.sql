SELECT
    manager_cik,
    report_date,
    filing_date,
    cusip,
    CAST(shares AS VARCHAR) AS shares,
    holding_lines
FROM tradesignal_gold.institutional_quarterly_positions
WHERE year BETWEEN '2025' AND '2026'
  AND report_date >= DATE '2025-01-01'
  AND cusip IN ('040413205', '594918104', '88160R101', '037833100', '67066G104', '023135106')
