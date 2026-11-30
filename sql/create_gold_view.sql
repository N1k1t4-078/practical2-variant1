CREATE OR REPLACE VIEW lakekeeper.gold.current_account_summary AS
SELECT
    account_status,
    city,
    count(*) AS account_count,
    sum(balance) AS total_balance
FROM lakekeeper.silver.account_scd2
WHERE is_current = true AND is_deleted = false
GROUP BY account_status, city;

SELECT *
FROM lakekeeper.gold.current_account_summary
ORDER BY account_status, city;
