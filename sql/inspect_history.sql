-- История по одному счёту: замените 1001 на интересующий account_id.
SELECT
    account_id,
    owner_name,
    account_status,
    city,
    balance,
    is_deleted,
    valid_from,
    valid_to,
    is_current,
    source_lsn
FROM lakekeeper.silver.account_scd2
WHERE account_id = 1001
ORDER BY valid_from, source_lsn;

-- Состояние счёта 1001 на текущий момент времени.
SELECT account_id, owner_name, account_status, city, balance
FROM lakekeeper.silver.account_scd2
WHERE account_id = 1001
  AND valid_from <= current_timestamp
  AND (valid_to IS NULL OR valid_to > current_timestamp)
  AND is_deleted = false;
