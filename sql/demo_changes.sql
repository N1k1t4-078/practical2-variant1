-- Выполнять ПОСЛЕ запуска стека и регистрации accounts-cdc-connector.
-- Каждый оператор фиксируется отдельно; Debezium читает committed WAL changes.

UPDATE public.accounts
SET owner_name = 'Anna Petrova-Smirnova',
    city = 'Saint Petersburg',
    balance = 131500.00
WHERE account_id = 1001;

SELECT pg_sleep(0.15);

UPDATE public.accounts
SET account_status = 'UNDER_REVIEW',
    city = 'Samara',
    balance = 81000.00
WHERE account_id = 1002;

SELECT pg_sleep(0.15);

INSERT INTO public.accounts (account_id, owner_name, account_status, city, balance)
VALUES (1004, 'Sergey Ivanov', 'ACTIVE', 'Novosibirsk', 54000.00)
ON CONFLICT (account_id) DO NOTHING;

SELECT pg_sleep(0.15);

-- DELETE отражается в SCD2 как закрытие предыдущей версии + tombstone.
DELETE FROM public.accounts WHERE account_id = 1003;
