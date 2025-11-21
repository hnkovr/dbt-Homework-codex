# Домашнее задание: dbt + ClickHouse на транзакциях

## Коротко о задании

- Цель: собрать мини‑проект dbt поверх ClickHouse (таблица `transactions_db.transactions`) и построить витрину качества данных с тестами.
- База (6–7 баллов):
  - Создать макрос (например, сегментация сумм транзакций) и витрину, где макрос используется.
  - Добавить простые тесты (`not_null`, уникальность, `accepted_values`).
- Продвинуто (8–10 баллов):
  - Подключить пакеты: `dbt_project_evaluator`, `dbt_expectations`, `elementary`, `dbt_utils`, `dbt_date`.
  - Добавить расширенные тесты качества (в т.ч. unit‑tests) и базовый мониторинг аномалий.
- Что проверить перед стартом: контейнеры ClickHouse/Kafka работают, данные загружены.
  - `make up` → дождитесь здоровья контейнеров (~30 сек)
  - `make load-data` (или `make load-real-data`)
  - Проверка: `docker exec -it clickhouse clickhouse-client --query "SELECT count() FROM transactions_db.transactions"`

---

## Подробное описание

### 1) Предпосылки и подготовка окружения

- Требования к репозиторию (актуальны для этого проекта):
  - Основные команды: `make up`, `make down`, `make init-db-optimized`, `make load-data`, `make query-optimized`, `make test`.
  - Данные лежат в `transactions_db.transactions` (ClickHouse в Docker).
- Локально установите dbt:
  - `pip install dbt-core dbt-clickhouse`
- Проверьте доступ к ClickHouse:
  - Хост: `localhost`, порт HTTP: `8123`, пользователь `default` без пароля (по умолчанию).
  - В ClickHouse БД‑имя соответствует понятию `schema` в dbt.

### 2) Структура проекта dbt

Добавьте каталог `dbt/` в корне репозитория:

```
/dbt
  dbt_project.yml
  packages.yml
  /models
    /sources
      sources.yml
    /staging
      stg_transactions.sql
      stg_transactions.yml
    /marts
      mart_daily_state_metrics.sql
      mart_daily_state_metrics.yml
    /dim
      dim_date.sql               # (для 8–10)
      dim_date.yml               # (для 8–10)
    /unit                        # (для 8–10)
      input_transactions_small.sql
      expected_mart_small.sql
      unit.yml
  /macros
    amount_bucket.sql
  /seeds
    states.csv
    unit/test_transactions_small.csv
```

Добавьте в `.gitignore` строки:

```
dbt/target/
dbt/logs/
```

Создайте профиль `~/.dbt/profiles.yml` (пример):

```yaml
clickhouse_hw:
  target: dev
  outputs:
    dev:
      type: clickhouse
      host: localhost
      port: 8123
      schema: analytics        # БД для ваших моделей dbt
      user: default
      password: ""
      secure: false
      verify: false
```

Пояснения:
- В ClickHouse `schema` = имя базы. Рекомендуется отдельная БД `analytics` под модели dbt.
- Создать БД при первом запуске может сам адаптер; если нужно — создайте вручную в ClickHouse.

Проверьте соединение:
- Перейдите в каталог `dbt/`: `cd dbt`
- `dbt debug`

### 3) Источник данных (sources)

`models/sources/sources.yml` (минимально для 6–7 баллов):

```yaml
version: 2

sources:
  - name: transactions_db
    schema: transactions_db
    tables:
      - name: transactions
        description: "Сырые транзакции из ClickHouse"
        columns:
          - name: transaction_id
            description: "Уникальный ID транзакции"
          - name: user_id
          - name: state
          - name: amount
          - name: event_time
```

### 4) Макрос (обязательно для 6–7)

`macros/amount_bucket.sql` — сегментация суммы транзакции на категории.

```sql
{% macro amount_bucket(column, low=100, high=1000) %}
    CASE
        WHEN {{ column }} < {{ low }} THEN 'low'
        WHEN {{ column }} >= {{ high }} THEN 'high'
        ELSE 'mid'
    END
{% endmacro %}
```

### 5) Staging‑модель (обязательно для 6–7)

`models/staging/stg_transactions.sql` — приведение типов, выделение даты, применение макроса.

```sql
{{ config(materialized='view') }}

WITH src AS (
    SELECT
        transaction_id,
        user_id,
        state,
        toFloat64(amount)                                   AS amount,
        toDate(event_time)                                  AS txn_date,
        {{ amount_bucket('toFloat64(amount)', 100, 1000) }} AS amount_bucket
    FROM {{ source('transactions_db', 'transactions') }}
)

SELECT *
FROM src
```

`models/staging/stg_transactions.yml` — базовые тесты и документация.

```yaml
version: 2

models:
  - name: stg_transactions
    description: "Staging-трансформация транзакций"
    columns:
      - name: transaction_id
        tests: [not_null]
      - name: txn_date
        tests: [not_null]
      - name: state
        tests: [not_null]
      - name: amount
        tests: [not_null]
      - name: amount_bucket
        tests:
          - accepted_values:
              values: ['low', 'mid', 'high']
```

### 6) Витрина (обязательно для 6–7)

`models/marts/mart_daily_state_metrics.sql` — дневные метрики по штатам.

```sql
{{ config(materialized='table') }}

SELECT
    txn_date,
    state,
    COUNT()                                 AS txns_cnt,
    SUM(amount)                              AS total_amount,
    AVG(amount)                              AS avg_amount,
    quantileExact(0.95)(amount)              AS p95_amount,
    MAX(amount)                              AS max_amount,
    CAST(SUM(amount_bucket = 'high') AS Float64) / COUNT() AS high_share
FROM {{ ref('stg_transactions') }}
GROUP BY
    txn_date,
    state
```

`models/marts/mart_daily_state_metrics.yml` — простые тесты.

```yaml
version: 2

models:
  - name: mart_daily_state_metrics
    description: "Дневные метрики транзакций по штатам"
    tests:
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns: [txn_date, state]
    columns:
      - name: txn_date
        tests: [not_null]
      - name: state
        tests: [not_null]
      - name: txns_cnt
        tests: [not_null]
      - name: total_amount
        tests: [not_null]
```

### 7) Seeds (справочники)

`seeds/states.csv` — список допустимых штатов (используйте ваши коды). Пример:

```csv
state
CA
TX
NY
FL
WA
```

Загрузить seeds: `dbt seed`.

### 8) Запуск базового контура (6–7 баллов)

1. Установить зависимости пакетов (пока можно без внешних):
   - `dbt deps`
2. Прогнать модели и тесты:
   - `dbt run`
   - `dbt test`
3. Результат: должна создаться таблица `analytics.mart_daily_state_metrics` в ClickHouse и пройти тесты.

### 9) Продвинутый уровень (8–10 баллов)

Добавьте пакеты в `packages.yml`:

```yaml
packages:
  - package: dbt-labs/dbt_utils
    version: ">=1.0.0"
  - package: calogica/dbt_expectations
    version: ">=0.10.0"
  - package: elementary-data/elementary
    version: ">=0.11.0"
  - package: dbt-labs/dbt_project_evaluator
    version: ">=0.9.0"
  - package: dbt-labs/dbt_date
    version: ">=0.10.0"
```

Обновите зависимости: `dbt deps`.

#### 9.1) Дата‑измерение и обогащение витрины

- Создайте `models/dim/dim_date.sql` (используйте `dbt_date`):

```sql
{{ config(materialized='table') }}

SELECT *
FROM {{ dbt_date.get_date_dimension('2020-01-01', '2030-01-01') }}
```

- Присоедините к витрине календарные признаки (пример — неделя, выходной) и добавьте KPI по дням недели.

#### 9.2) Расширенные тесты качества

Добавьте в модели/колонки проверки из `dbt_expectations` и `dbt_utils`, например:

```yaml
models:
  - name: stg_transactions
    columns:
      - name: amount
        tests:
          - dbt_expectations.expect_column_values_to_be_between:
              min_value: 0
      - name: state
        tests:
          - dbt_expectations.expect_column_values_to_be_in_set:
              value_set: ref('states')
  - name: mart_daily_state_metrics
    tests:
      - dbt_utils.recency:
          datepart: day
          field: txn_date
          interval: 3
```

Примечание: `recency` проверяет, что данные обновлялись за последние N дней/часов.

#### 9.3) Unit‑тесты (сравнение эталонного результата)

- Подготовьте маленький набор входных данных: `seeds/unit/test_transactions_small.csv`, например:

```csv
transaction_id,user_id,state,amount,event_time
1,101,CA,50,2024-01-01 10:00:00
2,101,CA,1000,2024-01-01 11:00:00
3,102,TX,200,2024-01-02 12:00:00
4,103,NY,5,2024-01-02 13:00:00
5,103,NY,1200,2024-01-02 14:00:00
```

- Cмоделируйте вход как модель:

`models/unit/input_transactions_small.sql`

```sql
SELECT * FROM {{ ref('test_transactions_small') }}
```

- Опишите ожидаемую витрину на этом наборе:

`models/unit/expected_mart_small.sql`

```sql
WITH base AS (
    SELECT
        toDate(event_time) AS txn_date,
        state,
        toFloat64(amount)  AS amount,
        CASE
            WHEN toFloat64(amount) < 100 THEN 'low'
            WHEN toFloat64(amount) >= 1000 THEN 'high'
            ELSE 'mid'
        END AS amount_bucket
    FROM {{ ref('test_transactions_small') }}
)
SELECT
    txn_date,
    state,
    COUNT()                                AS txns_cnt,
    SUM(amount)                             AS total_amount,
    AVG(amount)                             AS avg_amount,
    quantileExact(0.95)(amount)             AS p95_amount,
    MAX(amount)                             AS max_amount,
    CAST(SUM(amount_bucket = 'high') AS Float64) / COUNT() AS high_share
FROM base
GROUP BY txn_date, state
```

- Примените логику витрины к `input_transactions_small` (можно сделать отдельную модель `mart_daily_state_metrics__unit.sql`, которая повторяет витрину, но читает из `ref('input_transactions_small')`).
- Добавьте тест равенства:

`models/unit/unit.yml`

```yaml
version: 2

models:
  - name: mart_daily_state_metrics__unit
    tests:
      - dbt_utils.equality:
          compare_model: ref('expected_mart_small')
```

#### 9.4) Elementary (базовый мониторинг)

- Подключите пакет `elementary` (см. `packages.yml`) и запустите `dbt test` — пакет добавляет собственные тесты/метрики.
- Добавьте минимум 2 проверки аномалий:
  - Количество строк по дням в `stg_transactions` или витрине (аномальные всплески/провалы).
  - Аномалии распределения `amount` (квантили/средние).
- Приложите к PR логи/скриншоты запуска elementary (допустим вывод CLI/консоли).

Примечание: точный синтаксис и макросы elementary зависят от версии — используйте примеры из документации пакета, выбрав проверку на аномалии по времени и по колонке.

#### 9.5) dbt Project Evaluator

- Запустите проверки качества проекта:
  - `dbt deps`
  - `dbt run -s dbt_project_evaluator.*`
  - `dbt test -s dbt_project_evaluator.*`
- Устраните ключевые замечания (описания моделей/колонок, контракты, нейминг) и приложите список правил, которые прошли/провалились, с краткими комментариями.

#### 9.6) Производительность (опционально)

- Для ClickHouse можно добавить в материализацию витрины партиционирование и сортировку:

```sql
{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by=['txn_date', 'state'],
    partition_by=['txn_date']
  )
}}
```

(Параметры `engine`, `order_by`, `partition_by` поддерживаются адаптером `dbt-clickhouse` — проверьте актуальную версию и синтаксис.)

### 10) Команды

- Полный цикл: `dbt deps && dbt seed && dbt run && dbt test`
- Точечно: `dbt run -s staging`, `dbt test -s mart_daily_state_metrics`
- Документация (опционально): `dbt docs generate && dbt docs serve`

### 11) Что сдать

- PR в репозиторий с каталогом `dbt/` и файлами:
  - `dbt_project.yml`, `packages.yml`
  - `models/` (sources, staging, marts, dim, unit)
  - `macros/amount_bucket.sql`
  - `seeds/states.csv`, `seeds/unit/test_transactions_small.csv`
  - (опционально) `results/mart_daily_state_metrics.csv`
- В описании PR приложите:
  - Версии `dbt-core` и `dbt-clickhouse`
  - Команды, которые запускались (`dbt deps/run/test`, и для 8–10 — elementary/evaluator)
  - Скриншот/лог `dbt test` (все тесты зелёные) и вывод elementary
  - Для 8–10 — список добавленных тестов с краткой мотивацией и 1 unit‑тест с эталоном

### 12) Критерии оценки

- 6–7 баллов:
  - Есть макрос и он реально используется в расчёте витрины
  - Витрина корректно собирается, описана и покрыта простыми тестами
  - Простейшие тесты (`not_null`, уникальность, `accepted_values`) проходят
- 8–10 баллов:
  - Подключены пакеты (`dbt_utils`, `dbt_project_evaluator`, `dbt_expectations`, `elementary`, `dbt_date`)
  - Добавлены расширенные тесты качества данных + минимум 1 unit‑тест
  - Есть проверки elementary с логами/скринами
  - dbt Project Evaluator отработал, ключевые замечания устранены или аргументированы

### 13) Проверки и отладка

- Убедитесь, что контейнеры здоровы: `make up` (и подождать ~30 сек)
- Данные присутствуют: `docker exec -it clickhouse clickhouse-client --query "SELECT count() FROM transactions_db.transactions"`
- Частые проблемы:
  - Неверный профиль dbt (`profiles.yml`) — проверьте `type: clickhouse`, `host`, `port`, `schema`.
  - Нет прав на создание БД/таблиц — используйте пользователя `default` без пароля или настройте своего.
  - Версии пакетов — фиксируйте разумные версии в `packages.yml`.

Удачи! Если нужна заготовка `dbt_project.yml` или точные шаблоны для elementary — добавьте issue/запрос в PR, выдам готовые сниппеты под вашу версию пакетов.

