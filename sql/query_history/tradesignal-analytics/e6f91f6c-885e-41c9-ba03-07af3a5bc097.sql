WITH

-- 1. Insider analytics validation
insider AS (
    SELECT
        COUNT(*) AS total,
        COUNT_IF(ticker IS NULL OR TRIM(ticker) = '') AS missing_ticker,
        COUNT_IF(transaction_value IS NULL OR transaction_value <= 0) AS invalid_value,
        COUNT_IF(transaction_date > filing_date) AS invalid_transaction_date,
        COUNT_IF(event_date <= filing_date) AS invalid_event_date,
        COUNT_IF(filing_date IS NULL OR transaction_date IS NULL) AS missing_dates,
        COUNT(abnormal_return_1d) AS returns_1d,
        COUNT(abnormal_return_7d) AS returns_7d,
        COUNT(abnormal_return_30d) AS returns_30d,
        COUNT(abnormal_return_90d) AS returns_90d,

        COUNT_IF(
            ABS(abnormal_return_1d -
            (stock_return_1d - market_return_1d)) > 1e-8
            OR ABS(abnormal_return_7d -
            (stock_return_7d - market_return_7d)) > 1e-8
            OR ABS(abnormal_return_30d -
            (stock_return_30d - market_return_30d)) > 1e-8
            OR ABS(abnormal_return_90d -
            (stock_return_90d - market_return_90d)) > 1e-8
        ) AS formula_errors

    FROM tradesignal_gold.insider_analytics
),

-- 2. Institutional quarterly positions
positions AS (
    SELECT
        COUNT(*) AS total,
        COUNT_IF(manager_cik IS NULL OR cusip IS NULL) AS missing_keys,
        COUNT_IF(report_date IS NULL OR filing_date IS NULL) AS missing_dates,
        COUNT_IF(shares IS NULL OR shares < 0) AS invalid_shares,
        COUNT_IF(filing_date < report_date) AS invalid_filing_date,
        COUNT_IF(holding_lines IS NULL OR holding_lines <= 0) AS invalid_holding_lines
    FROM tradesignal_gold.institutional_quarterly_positions
),

position_duplicates AS (
    SELECT COALESCE(SUM(n - 1), 0) AS duplicates
    FROM (
        SELECT manager_cik, report_date, cusip,
               COUNT(*) AS n
        FROM tradesignal_gold.institutional_quarterly_positions
        GROUP BY manager_cik, report_date, cusip
        HAVING COUNT(*) > 1
    )
),

-- 3. Institutional holdings changes
changes AS (
    SELECT
        COUNT(*) AS total,

        COUNT_IF(change_type = 'NEW') AS new_positions,
        COUNT_IF(change_type = 'INCREASED') AS increased,
        COUNT_IF(change_type = 'REDUCED') AS reduced,
        COUNT_IF(change_type = 'UNCHANGED') AS unchanged,
        COUNT_IF(change_type = 'EXITED') AS exited,

        COUNT_IF(
            change_type IS NULL OR change_type NOT IN (
                'NEW', 'INCREASED', 'REDUCED',
                'UNCHANGED', 'EXITED'
            )
        ) AS invalid_classification,

        COUNT_IF(
            share_change IS NULL OR
            ABS(
                CAST(share_change AS DOUBLE) -
                (
                    COALESCE(CAST(current_shares AS DOUBLE), 0) -
                    COALESCE(CAST(previous_shares AS DOUBLE), 0)
                )
            ) > 0.000001
        ) AS share_formula_errors,

        COUNT_IF(
            (change_type = 'NEW'
                AND NOT (
                    COALESCE(previous_shares, 0) = 0
                    AND current_shares > 0
                ))
            OR
            (change_type = 'EXITED'
                AND NOT (
                    COALESCE(current_shares, 0) = 0
                    AND previous_shares > 0
                ))
            OR
            (change_type = 'INCREASED'
                AND NOT (
                    previous_shares > 0
                    AND current_shares > previous_shares
                ))
            OR
            (change_type = 'REDUCED'
                AND NOT (
                    current_shares > 0
                    AND current_shares < previous_shares
                ))
            OR
            (change_type = 'UNCHANGED'
                AND current_shares <> previous_shares)
        ) AS classification_errors,

        COUNT_IF(previous_report_date >= report_date)
            AS invalid_quarter_sequence,

        COUNT_IF(filing_date < report_date)
            AS invalid_filing_date

    FROM tradesignal_gold.institutional_holdings_changes
),

-- 4. Institutional return analytics
institutional AS (
    SELECT
        COUNT(*) AS total,

        COUNT_IF(ticker IS NOT NULL AND TRIM(ticker) <> '')
            AS mapped,

        COUNT_IF(ticker IS NULL OR TRIM(ticker) = '')
            AS unmapped,

        COUNT(abnormal_return_1d) AS returns_1d,
        COUNT(abnormal_return_7d) AS returns_7d,
        COUNT(abnormal_return_30d) AS returns_30d,
        COUNT(abnormal_return_90d) AS returns_90d,

        COUNT_IF(event_date <= filing_date)
            AS invalid_event_date,

        COUNT_IF(
            (ticker IS NULL OR TRIM(ticker) = '')
            AND (
                abnormal_return_1d IS NOT NULL
                OR abnormal_return_7d IS NOT NULL
                OR abnormal_return_30d IS NOT NULL
                OR abnormal_return_90d IS NOT NULL
            )
        ) AS unmapped_with_returns,

        COUNT_IF(
            ABS(abnormal_return_1d -
            (stock_return_1d - market_return_1d)) > 1e-8
            OR ABS(abnormal_return_7d -
            (stock_return_7d - market_return_7d)) > 1e-8
            OR ABS(abnormal_return_30d -
            (stock_return_30d - market_return_30d)) > 1e-8
            OR ABS(abnormal_return_90d -
            (stock_return_90d - market_return_90d)) > 1e-8
        ) AS formula_errors

    FROM tradesignal_gold.institutional_return_analytics
),

-- 5. Insider clusters
clusters AS (
    SELECT
        COUNT(*) AS total,
        COUNT_IF(purchase_cluster) AS purchase_clusters,
        COUNT_IF(sale_cluster) AS sale_clusters,

        COUNT_IF(
            purchase_filings < 0
            OR sale_filings < 0
            OR purchase_filings_7_sessions < 0
            OR sale_filings_7_sessions < 0
        ) AS negative_counts,

        COUNT_IF(
            purchase_filings_7_sessions < purchase_filings
            OR sale_filings_7_sessions < sale_filings
        ) AS rolling_count_errors,

        COUNT_IF(
            ticker IS NULL OR event_date IS NULL
        ) AS missing_keys

    FROM tradesignal_gold.insider_clusters
),

-- 6. Combined signals
signals AS (
    SELECT
        COUNT(*) AS total,

        COUNT_IF(same_direction_purchase)
            AS purchase_signals,

        COUNT_IF(same_direction_sale)
            AS sale_signals,

        COUNT_IF(
            same_direction_purchase
            AND same_direction_sale
        ) AS overlapping_signals,

        COUNT_IF(
            same_direction_purchase
            AND COALESCE(increasing_managers, 0) <= 0
        ) AS invalid_purchase_signals,

        COUNT_IF(
            same_direction_sale
            AND COALESCE(decreasing_managers, 0) <= 0
        ) AS invalid_sale_signals,

        COUNT(abnormal_return_1d) AS returns_1d,
        COUNT(abnormal_return_7d) AS returns_7d,
        COUNT(abnormal_return_30d) AS returns_30d,
        COUNT(abnormal_return_90d) AS returns_90d,

        COUNT_IF(
            ABS(abnormal_return_1d -
            (stock_return_1d - market_return_1d)) > 1e-8
            OR ABS(abnormal_return_7d -
            (stock_return_7d - market_return_7d)) > 1e-8
            OR ABS(abnormal_return_30d -
            (stock_return_30d - market_return_30d)) > 1e-8
            OR ABS(abnormal_return_90d -
            (stock_return_90d - market_return_90d)) > 1e-8
        ) AS formula_errors

    FROM tradesignal_gold.combined_signals
),

signal_duplicates AS (
    SELECT COALESCE(SUM(n - 1), 0) AS duplicates
    FROM (
        SELECT ticker, event_date, COUNT(*) AS n
        FROM tradesignal_gold.combined_signals
        GROUP BY ticker, event_date
        HAVING COUNT(*) > 1
    )
),

-- 7. Dashboard aggregations
dashboard AS (
    SELECT
        COUNT(*) AS total,

        COUNT_IF(
            records IS NULL OR records < 0
        ) AS invalid_records,

        COUNT_IF(
            observations_1d > records
            OR observations_7d > records
            OR observations_30d > records
            OR observations_90d > records
            OR observations_1d < 0
            OR observations_7d < 0
            OR observations_30d < 0
            OR observations_90d < 0
        ) AS invalid_observations,

        COUNT_IF(
            stddev_abnormal_return_1d < 0
            OR stddev_abnormal_return_7d < 0
            OR stddev_abnormal_return_30d < 0
            OR stddev_abnormal_return_90d < 0
        ) AS invalid_stddev,

        COUNT_IF(
            (observations_1d = 0
                AND mean_abnormal_return_1d IS NOT NULL)
            OR (observations_7d = 0
                AND mean_abnormal_return_7d IS NOT NULL)
            OR (observations_30d = 0
                AND mean_abnormal_return_30d IS NOT NULL)
            OR (observations_90d = 0
                AND mean_abnormal_return_90d IS NOT NULL)
        ) AS invalid_empty_means

    FROM tradesignal_gold.dashboard_aggregations
),

-- 8. Consolidate validation results
results AS (

    SELECT
        '01_Insider' AS dataset,
        metric,
        actual,
        expected
    FROM insider
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'Missing tickers',
            'Invalid transaction values',
            'Invalid transaction dates',
            'Invalid event dates',
            'Missing required dates',
            'Return formula errors',
            'Available 1d returns',
            'Available 7d returns',
            'Available 30d returns',
            'Available 90d returns'
        ],
        ARRAY[
            total,
            missing_ticker,
            invalid_value,
            invalid_transaction_date,
            invalid_event_date,
            missing_dates,
            formula_errors,
            returns_1d,
            returns_7d,
            returns_30d,
            returns_90d
        ],
        ARRAY[
            3278000, 0, 0, 0, 0, 0, 0,
            NULL, NULL, NULL, NULL
        ]
    ) AS t(metric, actual, expected)

    UNION ALL

    SELECT
        '02_Quarterly_Positions',
        metric, actual, expected
    FROM positions
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'Missing keys',
            'Missing dates',
            'Invalid shares',
            'Invalid filing dates',
            'Invalid holding lines'
        ],
        ARRAY[
            total, missing_keys, missing_dates,
            invalid_shares, invalid_filing_date,
            invalid_holding_lines
        ],
        ARRAY[71617709, 0, 0, 0, 0, 0]
    ) AS t(metric, actual, expected)

    UNION ALL

    SELECT
        '02_Quarterly_Positions',
        'Duplicate manager-quarter-CUSIP keys',
        duplicates, 0
    FROM position_duplicates

    UNION ALL

    SELECT
        '03_Holdings_Changes',
        metric, actual, expected
    FROM changes
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'NEW positions',
            'INCREASED positions',
            'REDUCED positions',
            'UNCHANGED positions',
            'EXITED positions',
            'Invalid classification',
            'Share change formula errors',
            'Classification logic errors',
            'Invalid quarter sequence',
            'Invalid filing dates'
        ],
        ARRAY[
            total, new_positions, increased,
            reduced, unchanged, exited,
            invalid_classification,
            share_formula_errors,
            classification_errors,
            invalid_quarter_sequence,
            invalid_filing_date
        ],
        ARRAY[
            74438655,
            8808803,
            23267519,
            22029362,
            12214496,
            8118475,
            0, 0, 0, 0, 0
        ]
    ) AS t(metric, actual, expected)

    UNION ALL

    SELECT
        '04_Institutional_Returns',
        metric, actual, expected
    FROM institutional
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'Mapped records',
            'Unmapped records',
            'Invalid event dates',
            'Unmapped records with returns',
            'Return formula errors',
            'Available 1d returns',
            'Available 7d returns',
            'Available 30d returns',
            'Available 90d returns'
        ],
        ARRAY[
            total, mapped, unmapped,
            invalid_event_date,
            unmapped_with_returns,
            formula_errors,
            returns_1d, returns_7d,
            returns_30d, returns_90d
        ],
        ARRAY[
            74438655, 53147669, 21290986,
            0, 0, 0,
            NULL, NULL, NULL, NULL
        ]
    ) AS t(metric, actual, expected)

    UNION ALL

    SELECT
        '05_Insider_Clusters',
        metric, actual, expected
    FROM clusters
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'Purchase clusters',
            'Sale clusters',
            'Negative filing counts',
            'Rolling count errors',
            'Missing keys'
        ],
        ARRAY[
            total, purchase_clusters,
            sale_clusters, negative_counts,
            rolling_count_errors, missing_keys
        ],
        ARRAY[853860, NULL, NULL, 0, 0, 0]
    ) AS t(metric, actual, expected)

    UNION ALL

    SELECT
        '06_Combined_Signals',
        metric, actual, expected
    FROM signals
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'Purchase signals',
            'Sale signals',
            'Overlapping signals',
            'Invalid purchase signals',
            'Invalid sale signals',
            'Return formula errors',
            'Available 1d returns',
            'Available 7d returns',
            'Available 30d returns',
            'Available 90d returns'
        ],
        ARRAY[
            total, purchase_signals,
            sale_signals, overlapping_signals,
            invalid_purchase_signals,
            invalid_sale_signals,
            formula_errors,
            returns_1d, returns_7d,
            returns_30d, returns_90d
        ],
        ARRAY[
            126097, NULL, NULL, NULL,
            0, 0, 0,
            NULL, NULL, NULL, NULL
        ]
    ) AS t(metric, actual, expected)

    UNION ALL

    SELECT
        '06_Combined_Signals',
        'Duplicate ticker-event keys',
        duplicates, 0
    FROM signal_duplicates

    UNION ALL

    SELECT
        '07_Dashboard',
        metric, actual, expected
    FROM dashboard
    CROSS JOIN UNNEST(
        ARRAY[
            'Total records',
            'Invalid record counts',
            'Invalid observation counts',
            'Negative standard deviations',
            'Invalid empty observation means'
        ],
        ARRAY[
            total, invalid_records,
            invalid_observations,
            invalid_stddev,
            invalid_empty_means
        ],
        ARRAY[140, 0, 0, 0, 0]
    ) AS t(metric, actual, expected)
)

-- 9. Final validation report
SELECT
    dataset,
    metric,
    expected,
    actual,

    CASE
        WHEN expected IS NULL THEN NULL
        ELSE actual - expected
    END AS difference,

    CASE
        WHEN expected IS NULL THEN 'INFORMATIONAL'
        WHEN actual = expected THEN 'PASSED'
        ELSE 'REVIEW_REQUIRED'
    END AS validation_status

FROM results
ORDER BY dataset, metric
