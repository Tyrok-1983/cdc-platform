# CDC-платформа: PostgreSQL → Debezium → Kafka → ClickHouse

Pet-проект для портфолио: end-to-end пайплайн Change Data Capture.
Изменения в PostgreSQL стримятся через Debezium в Kafka, консюмер на Spring Boot
идемпотентно записывает их в ClickHouse. Сверху — мониторинг (Grafana) и
тесты отказоустойчивости (хаос-тесты, Toxiproxy).

## Требуется только Docker

Проект собирается и запускается на любой машине, где установлен Docker —
локальные JDK и Maven не нужны. Сборка — multi-stage Dockerfile: этап сборки
(JDK + Maven), этап запуска (slim-образ только с JRE, компилятор внутрь не попадает).
Docker Compose собирает образы сам.

```bash
git clone <repo> && cd <repo>
docker compose up --build
```

## Диаграмма архитектуры

```
+---------------+     +---------------------+     +--------+     +--------------------------+     +---------------+
| PostgreSQL 16 | --> | Debezium Connect    | --> | Kafka  | --> | Spring Boot 3.5 consumer | --> | ClickHouse    |
| wal=logical   | CDC | 2.7 (pgoutput)      |     | топик: |     | парсинг, retry+CB, DLQ   |     | 24.8 LTS      |
+---------------+     +---------------------+     | dbserver1    | идемпотентная запись     |     | Replacing-    |
                                                  | .shop.orders | (ReplacingMergeTree)     |     | MergeTree     |
                                                  +------------- |+--------------------------+     +---------------+
                                                     |                    |
                                                     v                    v
                                                cdc-dlq (DLQ)      /actuator/prometheus
                                                                          |
                          +---------------------+     +------------------+
                          | Grafana (дашборд)   | <-- | Prometheus       |
                          | лаг, ошибки, объёмы |     | + kafka-exporter |
                          +---------------------+     +------------------+
```

## Стек и почему такие версии

| Компонент | Версия | Почему |
|---|---|---|
| Java | 21 | текущая LTS |
| Spring Boot | 3.5 | актуальная ветка 3.x, поддержка Java 21 |
| PostgreSQL | 16 | wal_level=logical, pgoutput |
| Debezium Connect | 2.7 | последняя стабильная ветка 2.x |
| Kafka | Confluent 7.8 (Kafka 3.9) | зоокипер-режим для простоты локального стенда |
| ClickHouse | 24.8 | LTS-ветка |
| Grafana | 11 | актуальная |

## Быстрый старт

```bash
docker compose up --build

# отдельный терминал: регистрация коннектора на PostgreSQL
./scripts/register-connector.sh

# дымовой сценарий: INSERT в Postgres -> строка в ClickHouse
./scripts/smoke-test.sh
```

Проверка окружения:
- `curl localhost:8083/connectors` — REST API Debezium Connect (до регистрации: `[]`)
- Kafka UI: http://localhost:8085 — топик `dbserver1.shop.orders`
- Grafana: http://localhost:3000 (admin/admin), дашборд «CDC Platform»

Вставить данные руками:
```bash
docker compose exec postgres psql -U postgres -d shop -c "INSERT INTO shop.orders (customer, amount, status) VALUES ('Alice', 99.90, 'NEW');"
```

Проверить запись в ClickHouse:
```bash
docker compose exec clickhouse clickhouse-client --query "SELECT id, customer, amount, status, op, ver FROM shop.shop_orders FINAL ORDER BY id"

```

## Идемпотентная запись

Событие Debezium имеет `source.ts_ms` — оно используется как версия `ver`.
Повторная обработка того же события пишет строку с тем же `(id, ver)`:
`ReplacingMergeTree(ver) ORDER BY id` схлопывает дубль при слиянии,
чтение — через `SELECT ... FINAL`. Следствие: kill -9 консюмера посреди батча
и рестарт не дают дублей в результатах запросов, offset не теряется
(`enable.auto.commit=false`, ack-mode=record, коммит только после успешной записи).

## Отказоустойчивость

| Паттерн | Реализация | Чем подтверждён |
|---|---|---|
| Идемпотентная запись | ReplacingMergeTree(ver), ORDER BY id | `verify-idempotency.sh` + интеграционный тест |
| Ретрай на временные ошибки | Resilience4j Retry, экспоненциальный backoff | `ClickHouseWriterTest.transientFailureIsRetriedThreeTimesThenPropagates` |
| Circuit breaker | Resilience4j CB на записи в ClickHouse; открытый CB трактуется как временный сбой (событие не уходит в DLQ) | `ClickHouseWriterTest.circuitBreakerOpensAndRejectsCallsWithoutTouchingJdbc` + `circuitBreakerOpenIsTreatedAsTransient` |
| Пауза потребления при недоступности БД | seek назад + pause партиции, offset не подтверждается | `CdcErrorHandlerTest.transientFailureSeeksBackAndPausesPartition` + `circuitBreakerOpenPausesInsteadOfDlq` |
| DLQ | «Ядовитые» сообщения в топик `cdc-dlq` с полным контекстом | `DlqPublisherTest` + интеграционный `malformedMessageGoesToDlq` |
| Хаос-тест: kill консюмера | рестарт посреди обработки | `scripts/chaos-kill-consumer.sh` + `verify-idempotency.sh` |
| Хаос-тест: сетевые сбои | Toxiproxy между консюмером и ClickHouse/Kafka | `scripts/chaos-network.sh` |

### Хаос-тесты руками

```bash
# 1. Сетевые сбои (таймаут ClickHouse, латентность Kafka):
$env:CLICKHOUSE_HOST = "toxiproxy"; $env:CLICKHOUSE_PORT = "18123"; docker compose up -d consumer --force-recreate
./scripts/chaos-network.sh        # наблюдать метрики в Grafana
./scripts/chaos-clean.sh          # снять токсины

# 2. Kill консюмера посреди батча:
./scripts/chaos-kill-consumer.sh
./scripts/verify-idempotency.sh   # дублей быть не должно
```

## Тестирование

- **Юнит-тесты** (JUnit 5 + Mockito): парсинг событий Debezium, маршрутизация в DLQ,
  маппинг полей в ClickHouse, retry/CB — это всё можно посмотреть в
  `consumer/src/test/java/com/example/cdc/...`.
- **Интеграционные** (Testcontainers, тег `integration`): реальный Debezium Connect
  в контейнере, PostgreSQL + Kafka + ClickHouse; сценарий «INSERT в Postgres → событие
  в ClickHouse» и «битое сообщение → cdc-dlq».
- В docker-сборке образа (локально и в CI) запускаются только юнит-тесты
  (`-DexcludedGroups=integration`) — Testcontainers-тестам нужен Docker-сокет,
  которого у сборки контейнера нет.

### Как запустить интеграционные тесты локально

Локальные JDK и Maven не нужны — тесты идут в контейнере с Maven и Docker-сокетом:

```bash
docker run --rm \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v "$(pwd)/consumer":/app -w /app \
  maven:3.9-eclipse-temurin-21 mvn test
```

(Если запускаете из контейнера — учтите, что тест-контейнеры Testcontainers будут
брать адреса из той же сети; при несовпадении имён хостов смотрите значения
Kafka/CH, которые тест подставляет динамически.)

## GitLab CI

`.gitlab-ci.yml`: сборка образа тем же multi-stage Dockerfile, что и локально;
юнит-тесты выполняются внутри этапа сборки — один путь сборки для CI и локальной машины.
На бесплатном тарифе gitlab.com хватает 400 CI-минут/мес.
Интеграционные тесты — локально (docker-in-docker на шаред-раннерах недоступен).

## Структура репозитория

```
docker-compose.yml              весь стек одной командой
postgres/init.sql               схема shop.orders, REPLICA IDENTITY FULL, CDC-пользователь
clickhouse/init.sql             ReplacingMergeTree(ver) ORDER BY id
connect/postgres-connector.json конфигурация Debezium-коннектора
consumer/                       Spring Boot консюмер (+ Dockerfile, тесты)
grafana/                        provisioning датасорсов и дашборда
prometheus/prometheus.yml       сбор метрик с consumer и kafka-exporter
toxiproxy/config.json           прокси clickhouse:18123 и kafka:19092
scripts/                        smoke-тесты, хаос-тесты, проверка идемпотентности
.gitlab-ci.yml                  CI: сборка образа + дымовые тесты
```

## Метрики консюмера

Имена ниже — как их видит Prometheus (Micrometer: точки заменяются на подчёркивания, счётчики получают суффикс `_total`).

- `cdc_events_received_total` — получено событий из Kafka
- `cdc_events_processed_total` — успешно записано в ClickHouse
- `cdc_write_errors_total` — ошибки записи (после ретраев)
- `cdc_dlq_published_total` — отправлено в DLQ
- лаг консюмера — метрика `kafka_consumergroup_lag` из kafka-exporter

## Дальше (этапы из плана)

- [x] docker-compose со всем стеком
- [x] регистрация коннектора (snapshot.mode=initial)
- [x] консюмер с идемпотентной записью
- [x] DLQ-топик
- [x] Grafana-дашборд
- [x] хаос-тесты (kill консюмера, Toxiproxy)
- [x] README + CI
