# Практическая работа №2 — вариант 1
## CDC → SCD Type 2 → Lakehouse

Локальный учебный стенд показывает путь изменения банковского справочника: PostgreSQL → Debezium → Kafka → Python consumer → Iceberg Lakehouse.

### Архитектура

Откройте редактируемую схему [architecture.drawio](architecture.drawio) или просмотрите [architecture.png](architecture.png). Полный отчёт: [отчет.md](отчет.md).

### Проверенный результат демонстрации

Локальный запуск проверен 1 декабря 2026 года. Debezium connector/task находились в состоянии RUNNING; контейнеры PostgreSQL, Kafka, Silo, Lakekeeper и Trino были Healthy, Python CDC consumer — Up.

После initial snapshot и выполнения `sql/demo_changes.sql` контрольный SQL вернул:
- Bronze events: **7**
- Silver versions: **7**
- Current versions (включая tombstone): **4**
- Current non-deleted accounts: **3**

Создано представление `lakekeeper.gold.current_account_summary`. Оно содержит три актуальные группы: ACTIVE / Novosibirsk (54 000.00), ACTIVE / Saint Petersburg (131 500.00), UNDER_REVIEW / Samara (81 000.00). Удалённый счёт 1003 исключён из Gold.

В репозитории в папке [`answer/`](answer/) уже опубликованы фактические доказательства: снимок `docker compose ps -a`, статус Debezium connector/task, выдержки логов Consumer, список Kafka-топиков, результаты acceptance-проверки и результат SELECT из Gold. Отдельные сырые диагностические файлы и отчёт по памяти можно дополнительно собрать локально скриптом `scripts/capture-evidence.ps1`.

### Состав проекта

- `source-db/` — PostgreSQL с таблицей `public.accounts` и начальными данными.
- `connect/` — конфигурация Debezium PostgreSQL connector.
- `consumer/` — Python consumer, который читает Kafka micro-batches, сохраняет исходные события в Bronze и материализует SCD Type 2 в Silver.
- `config/` — настройки Lakekeeper, Trino и Iceberg REST Catalog.
- `sql/` — SQL для демонстрации изменений, проверки истории и создания Gold view.
- `scripts/` — регистрация Debezium, инициализация Lakekeeper и сбор локальных доказательств.
- `tests/` — контракт ожидаемого демонстрационного сценария.
- `answer/` — папка для фактических логов и результатов локального запуска.

### Запуск в Windows PowerShell

1. Установите Docker Desktop и дождитесь статуса Running.
2. Распакуйте проект в отдельную папку и откройте PowerShell в корне проекта.
3. Создайте локальный файл окружения:

```powershell
Copy-Item .env.example .env
```

4. Проверьте конфигурацию:

```powershell
docker compose config --quiet
```

5. Запустите сервисы:

```powershell
docker compose up -d --build
```

6. Сохраните фактическое состояние:

```powershell
docker compose ps -a
```

7. Проверьте Debezium:

```powershell
curl.exe http://localhost:18083/connectors/accounts-cdc-connector/status
```

Затем следуйте инструкции [НАЧНИ_ОТСЮДА.md](НАЧНИ_ОТСЮДА.md). Техническое обоснование архитектуры приведено в [план.md](план.md), форма отчёта — в [отчет.md](отчет.md).

### Демонстрация SCD Type 2

После успешного первичного snapshot выполните демонстрационные изменения:

```powershell
docker compose exec source-db psql -U postgres -d bank -f /demo_changes.sql
```

Проверьте версии счетов и tombstone удалённой записи:

```powershell
docker compose exec trino trino --server http://localhost:8080 --user student --file /work/sql/inspect_history.sql
```

Создайте Gold-представление и проверьте контрольные условия:

```powershell
docker compose exec trino trino --server http://localhost:8080 --user student --file /work/sql/create_gold_view.sql
docker compose exec trino trino --server http://localhost:8080 --user student --file /work/sql/verify_acceptance.sql
```

### Важные замечания

- В Silver каждая версия счёта имеет интервал `valid_from` / `valid_to`; текущая версия отмечена `is_current = true`.
- Удаление сохраняется как tombstone с `is_deleted = true`, поэтому история не теряется.
- Kafka offsets подтверждаются после успешной записи micro-batch в Iceberg. При повторной доставке используется детерминированный `event_id`.
- `.env` содержит локальные пароли и исключён из Git. Не публикуйте его.
- Папка `answer/` должна содержать только фактические результаты, собранные после запуска на вашем компьютере. Ожидаемые значения из `tests/scenario-contract.json` не являются доказательством запуска.


### Итоговые файлы для сдачи

- [Отчёт](отчет.md) — заполнен: Бакунин Никита Вадимович; любимый десерт — морковный торт.
- [Архитектура PNG](architecture.png) — изображение для просмотра и вставки в отчёт.
- [Исходник draw.io](architecture.drawio) — редактируемая схема.
- [Фактические результаты](answer/README.md) — протокол контрольного запуска и SQL-проверок.

Перед публикацией не добавляйте локальный файл `.env`: в нём находятся параметры окружения и учебные credentials.
