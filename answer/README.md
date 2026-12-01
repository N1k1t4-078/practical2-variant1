# Фактические результаты запуска

Локальный запуск выполнен 1 декабря 2026 года в Windows PowerShell. Эти файлы содержат выдержки из фактического вывода команд, переданного владельцем проекта в ходе проверки. Это не синтетические тестовые результаты.

## Проверенная цепочка

PostgreSQL → Debezium PostgreSQL connector → Kafka → Python CDC Consumer → Trino → Iceberg (Lakekeeper + Silo).

Debezium connector и его task имели состояние RUNNING. Контейнеры PostgreSQL, Kafka, Debezium Connect, Silo, Lakekeeper и Trino были Healthy; Python Consumer — Up.

## Acceptance-проверка

После initial snapshot и выполнения `sql/demo_changes.sql` получены:
- Bronze events: 7;
- Silver versions: 7;
- Current versions (включая tombstone): 4;
- Current non-deleted accounts: 3;
- запрос на поиск нескольких текущих версий у одного счёта не вернул строк.

## Gold

Представление `lakekeeper.gold.current_account_summary` создано и проверено повторным SELECT. В нём три актуальные группы:
- ACTIVE / Novosibirsk — 1 счёт, баланс 54 000.00;
- ACTIVE / Saint Petersburg — 1 счёт, баланс 131 500.00;
- UNDER_REVIEW / Samara — 1 счёт, баланс 81 000.00.

Удалённый счёт 1003 в Gold не включён.

## Состав доказательств

- `docker.txt` — снимок состояния контейнеров (вывод `docker compose ps -a`);
- `connector-status.json` — ответ Debezium Connect о connector/task;
- `consumer.txt` — выдержки логов Consumer для snapshot и изменений;
- `kafka-topics.txt` — служебные топики Kafka;
- `acceptance.txt` — контрольные SQL-результаты Bronze/Silver;
- `gold.txt` — результат SELECT из Gold.

Для полного повторного сбора локальных диагностических файлов из корня проекта запустите в PowerShell:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\capture-evidence.ps1
```

Файл `.env` в репозиторий не добавляйте.
