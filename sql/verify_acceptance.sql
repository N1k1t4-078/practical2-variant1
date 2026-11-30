-- Контрольные проверки после initial snapshot и demo_changes.sql.
-- Ожидается: 7 Bronze events, 7 Silver versions, 4 current rows including tombstone,
-- 3 current non-deleted accounts. Это ожидаемые числа для чистого первого запуска.

SELECT 'bronze_events' AS metric, count(*) AS value
FROM lakekeeper.bronze.account_cdc_events
UNION ALL
SELECT 'silver_versions', count(*)
FROM lakekeeper.silver.account_scd2
UNION ALL
SELECT 'current_versions', count(*)
FROM lakekeeper.silver.account_scd2
WHERE is_current = true
UNION ALL
SELECT 'current_non_deleted', count(*)
FROM lakekeeper.silver.account_scd2
WHERE is_current = true AND is_deleted = false;

-- Должно вернуть 0 строк: более одной текущей версии у одного account_id.
SELECT account_id, count(*) AS current_versions
FROM lakekeeper.silver.account_scd2
WHERE is_current = true
GROUP BY account_id
HAVING count(*) > 1;

-- Удалённый счёт остаётся в истории как текущая tombstone-версия.
SELECT account_id, is_deleted, is_current, valid_from, valid_to
FROM lakekeeper.silver.account_scd2
WHERE account_id = 1003
ORDER BY valid_from;
