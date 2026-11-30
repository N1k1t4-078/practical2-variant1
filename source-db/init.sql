-- Учебный справочник счетов. Debezium читает committed changes из PostgreSQL WAL.
CREATE TABLE IF NOT EXISTS public.accounts (
    account_id BIGINT PRIMARY KEY,
    owner_name VARCHAR(160) NOT NULL,
    account_status VARCHAR(24) NOT NULL,
    city VARCHAR(100) NOT NULL,
    balance NUMERIC(14, 2) NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Для DELETE в before нужен полный предыдущий образ строки.
ALTER TABLE public.accounts REPLICA IDENTITY FULL;

CREATE OR REPLACE FUNCTION public.set_accounts_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_accounts_updated_at ON public.accounts;
CREATE TRIGGER trg_accounts_updated_at
BEFORE UPDATE ON public.accounts
FOR EACH ROW
EXECUTE FUNCTION public.set_accounts_updated_at();

INSERT INTO public.accounts (account_id, owner_name, account_status, city, balance)
VALUES
    (1001, 'Anna Petrova', 'ACTIVE', 'Moscow', 125000.00),
    (1002, 'Ivan Sidorov', 'ACTIVE', 'Kazan', 84500.50),
    (1003, 'Maria Volkova', 'FROZEN', 'Perm', 42000.00)
ON CONFLICT (account_id) DO NOTHING;
