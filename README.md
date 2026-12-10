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
+---------------+     +---------------------+     +--------+
| PostgreSQL 16 | --> | Debezium Connect    | --> | Kafka  |
| wal=logical   | CDC | 2.7 (pgoutput)      |     | топик: |
+---------------+     +---------------------+     | dbserver1
                                                  | .shop.orders
                                                  +---+----+
                                                      |
                              +-----------------------+------------------------+
                              |                                                |
                              v                                                v
                    +-----------------------------+                   cdc-dlq (DLQ)
                    | Spring Boot 3.5 consumer    |
                    | парсинг, retry + CB, DLQ    |
                    | идемпотентная запись        |
                    | (ReplacingMergeTree)        |
                    +-------------+---------------+
                                  | /actuator/prometheus
                                  v
                    +------------------+     +---------------------+
                    | Prometheus       | <-- | Grafana (дашборд)   |
                    | + kafka-exporter |     | лаг, ошибки, объёмы |
                    +------------------+     +---------------------+

                    ClickHouse 24.8 (ReplacingMergeTree) ^
```

## Стек и почему такие версии

| Компонент | Версия | Почему |
|---|---|---|
| Java | 21 | текущая LTS |
| Spring Boot | 3.5 | актуальная ветка 3.x, поддержка Java 21 |
| PostgreSQL | 16 | wal_level=logical, pgoutput |
| Debezium Connect | 2.7 | последняя стабильная ветка 2.x |
| Kafka | Confluent 7.8 (Kafka 3.9) | KRaft для простоты локального стенда |
| ClickHouse | 24.8 | LTS-ветка |
| Grafana | 11 | актуальная |

## Быстрый старт

```bash
docker compose up --build
```
 отдельный терминал: регистрация коннектора на PostgreSQL
```bash
./scripts/register-connector.sh
```
 дымовой сценарий: INSERT в Postgres -> строка в ClickHouse
```bash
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
docker compose exec clickhouse clickhouse-client --query "SELECT id, customer, amount, status, op, ver FROM shop.shop_orders FINAL WHERE deleted = 0 ORDER BY id"
```

## Идемпотентная запись

Версия события — `source.lsn`: позиция записи в WAL PostgreSQL, монотонно возрастает.
Повторная обработка того же события пишет строку с тем же `(id, ver=lsn)`:
`ReplacingMergeTree(ver) ORDER BY id` схлопывает дубль при слиянии, чтение живых
данных — `SELECT ... FINAL WHERE deleted = 0`.

Почему LSN, а не `ts_ms`: два UPDATE одной строки в пределах одной миллисекунды
получают одинаковый `ts_ms` — ReplacingMergeTree выбрал бы произвольную из них,
и последний апдейт терялся бы. LSN различает их всегда.

Снапшот-события (`op='r'`) не имеют LSN — версией служит 0: снапшот всегда
«старше» любого стримингового события (у тех LSN > 0), порядок версий сохраняется.

Удаления: DELETE из Postgres приходит как `op='d'` — в ClickHouse пишется
строка-надгробие с before-образом и `deleted=1`. FINAL выбирает строку с
максимальным ver, поэтому после DELETE живой версии у id не остаётся.
Все «живые» чтения — только с фильтром `WHERE deleted = 0` (см. скрипты и дашборд).

Следствие: kill -9 консюмера посреди батча и рестарт не дают дублей в результатах
запросов, offset не теряется (`enable.auto.commit=false`, ack-mode=record,
коммит только после успешной записи).

## Отказоустойчивость

| Паттерн | Реализация | Чем подтверждён |
|---|---|---|
| Идемпотентная запись | ReplacingMergeTree(ver=lsn), ORDER BY id | `verify-idempotency.sh` + интеграционный тест |
| Удаления | строка-надгробие `deleted=1`, чтение `FINAL WHERE deleted=0` | интеграционный тест + скрипты |
| Ретрай на временные ошибки | Resilience4j Retry, экспоненциальный backoff | `ClickHouseWriterTest.transientFailureIsRetriedThreeTimesThenPropagates` |
| Circuit breaker | Resilience4j CB на записи в ClickHouse; открытый CB трактуется как временный сбой (событие не уходит в DLQ) | `ClickHouseWriterTest.circuitBreakerOpensAndRejectsCallsWithoutTouchingJdbc` + `circuitBreakerOpenIsTreatedAsTransient` |
| Пауза потребления при недоступности БД | seek назад + pause партиции, offset не подтверждается | `CdcErrorHandlerTest.transientFailureSeeksBackAndPausesPartition` + `circuitBreakerOpenPausesInsteadOfDlq` |
| DLQ | «Ядовитые» сообщения в топик `cdc-dlq` с полным контекстом; обрабатываются per-record — валидные соседи из батча не затрагиваются | `DlqPublisherTest` + `CdcErrorHandlerTest.poisonMessageHandledPerRecordViaHandleOne` + интеграционный `malformedMessageGoesToDlq` |
| Хаос-тест: kill консюмера | рестарт посреди обработки | `scripts/chaos-kill-consumer.sh` + `verify-idempotency.sh` |
| Хаос-тест: сетевые сбои | Toxiproxy между консюмером и ClickHouse/Kafka | `scripts/chaos-network.sh` |

### Конфигурация Resilience4j — только properties

Все параметры retry и circuit breaker живут в `application.yml`, не в коде —
меняются без пересборки образа:

```yaml
resilience4j:
  retry:
    instances:
      clickhouse:
        max-attempts: 3
        wait-duration: 50ms
        enable-exponential-backoff: true
        exponential-backoff-multiplier: 2.0
  circuitbreaker:
    instances:
      clickhouse:
        sliding-window-type: COUNT_BASED
        sliding-window-size: 10
        minimum-number-of-calls: 10
        failure-rate-threshold: 50
        wait-duration-in-open-state: 10s
        permitted-number-of-calls-in-half-open-state: 3
```

Единственное, что нельзя выразить в yaml — предикат «какие ошибки временные»
(анализ причин и текстов исключений). Он задаётся `RetryConfigCustomizer` /
`CircuitBreakerConfigCustomizer` поверх yaml-конфига — см. `Resilience4jConfig`.

## Хаос-тесты руками

### 1. Направить consumer через прокси

Переменные для прокси задаём через файл `chaos.env` — compose подхватит их независимо
от сессии PowerShell. Файл лежит в корне проекта:

```
CLICKHOUSE_HOST=toxiproxy
CLICKHOUSE_PORT=18123
```

Запуск consumer через прокси:

```bash
docker compose --env-file chaos.env up -d consumer --force-recreate
```

Проверить, что переменные доехали до контейнера:

```bash
docker compose exec consumer env | Select-String CLICKHOUSE
```

Должно быть `CLICKHOUSE_HOST=toxiproxy` и `CLICKHOUSE_PORT=18123`.

### 2. Включить токсины (аналог chaos-network.sh)

В PowerShell нельзя передавать JSON с двойными кавычками прямо в `-d` curl.exe —
оболочка их съедает, и Toxiproxy отвечает
`invalid character 'n' looking for beginning of object key string`.
Записываем тело в файл и передаём через `-d "@файл"`:

```bash
Set-Content -Path toxic1.json -Value '{"name":"ch_timeout","type":"timeout","stream":"downstream","toxicity":1.0,"attributes":{"timeout":0}}' -Encoding Ascii
curl.exe -s -X POST http://localhost:8474/proxies/clickhouse/toxics -H "Content-Type: application/json" -d "@toxic1.json"

Set-Content -Path toxic2.json -Value '{"name":"kafka_latency","type":"latency","stream":"downstream","toxicity":1.0,"attributes":{"latency":500,"jitter":100}}' -Encoding Ascii
curl.exe -s -X POST http://localhost:8474/proxies/kafka/toxics -H "Content-Type: application/json" -d "@toxic2.json"
```

В ответе на каждый — JSON созданного токсина с `"toxicity":1`. Если токсины уже
существуют с прошлого прогона, сервер ответит `409 toxic already exists` — это
нормально, пересоздавать не нужно. Эндпоинт именно `/proxies/<имя>/toxics`, без
суффиксов: лишний сегмент пути (`.../toxics/down`) даёт 404 `toxic not found`,
потому что трактуется как имя токсина.

Нюанс: `Invoke-RestMethod` из Windows PowerShell 5.1 может заворачивать запросы
через системный HTTP-прокси (корпоративный или антивирусный) и получать
`User agent not allowed`. curl.exe ходит напрямую — используем его.

### 3. Нагрузка под токсинами

```bash
docker compose exec postgres psql -U postgres -d shop -c "INSERT INTO shop.orders (customer, amount, status) VALUES ('chaos-test', 77.00, 'NEW');"
docker compose logs consumer --tail 20 -f
```

Что смотреть в Grafana (http://localhost:3000, admin/admin):

- рост `cdc_write_errors_total`;
- открытие circuit breaker (consumer не падает, а переходит в режим защиты и ретраев);
- накопление событий в Kafka при недоступном ClickHouse.

Нюанс: toxic `kafka_latency` на текущий consumer не действует — он подключается
к Kafka напрямую (`kafka:9092`), а не через `toxiproxy:19092`. Токсин влияет
только на клиентов, идущих через прокси.

### 4. Снять токсины (аналог chaos-clean.sh)

```bash
curl.exe -s -X DELETE http://localhost:8474/proxies/clickhouse/toxics/ch_timeout
curl.exe -s -X DELETE http://localhost:8474/proxies/kafka/toxics/kafka_latency
```

Consumer должен догнать накопившиеся события: метрики возвращаются в норму,
данные в ClickHouse появляются с задержкой, но без потерь.

### 5. Вернуть consumer на прямой путь

Запуск без `--env-file`: compose подставит дефолты из
`${CLICKHOUSE_HOST:-clickhouse}` и `${CLICKHOUSE_PORT:-8123}`.

```bash
docker compose up -d consumer --force-recreate
```

Проверка:

```bash
docker compose exec consumer env | Select-String CLICKHOUSE
```

Ожидаем `CLICKHOUSE_HOST=clickhouse`, `CLICKHOUSE_PORT=8123`.

### 6. Проверка идемпотентности (аналог verify-idempotency.sh)

Дублей быть не должно (пустой ответ — тест пройден):

```bash
docker compose exec clickhouse clickhouse-client --query "SELECT id, count() FROM shop.shop_orders FINAL WHERE deleted = 0 GROUP BY id HAVING count() > 1"
```

И сверка количества строк между источником и приёмником (числа должны совпасть):

```bash
docker compose exec postgres psql -U postgres -d shop -t -c "SELECT count(*) FROM shop.orders"
docker compose exec clickhouse clickhouse-client --query "SELECT count() FROM shop.shop_orders FINAL WHERE deleted = 0"
```

### 7. Kill consumer'а посреди батча (аналог chaos-kill-consumer.sh)

```bash
# жёстко убить consumer, не дожидаясь graceful shutdown
docker compose kill -s KILL consumer
docker compose up -d consumer

# после рестарта consumer должен догнать пропущенные события — вставьте контрольную строку:
docker compose exec postgres psql -U postgres -d shop -c "INSERT INTO shop.orders (customer, amount, status) VALUES ('after-kill', 42.00, 'NEW');"

# проверка идемпотентности — дублей быть не должно
docker compose exec clickhouse clickhouse-client --query "SELECT id, count() FROM shop.shop_orders FINAL WHERE deleted = 0 GROUP BY id HAVING count() > 1"

# и сверка количества строк между источником и приёмником
docker compose exec postgres psql -U postgres -d shop -t -c "SELECT count(*) FROM shop.orders"
docker compose exec clickhouse clickhouse-client --query "SELECT count() FROM shop.shop_orders FINAL WHERE deleted = 0"
```

После тестов удалите временные `toxic1.json` и `toxic2.json` из корня проекта
(файл `chaos.env` оставьте — он нужен для следующих прогонов).

## Как устроен Kafka-прокси

У брокера есть отдельный листенер PLAINTEXT_PROXY, который «рекламируется» как
`toxiproxy:19092`. Клиент, подключившийся через прокси, получает из metadata
адрес того же прокси — весь трафик идёт через токсины. Без этого латентность
применялась бы только к первому соединению.

> Важно: текущий `cdc-consumer` подключается к Kafka напрямую (`kafka:9092`),
> поэтому токсин `kafka_latency` на него не действует — он влияет только на
> клиентов, идущих через `toxiproxy:19092`. Если нужно гонять consumer через
> прокси Kafka, добавьте переменные `KAFKA_BOOTSTRAP_SERVERS=toxiproxy:19092`
> при запуске (см. переменные окружения сервиса consumer в `docker-compose.yml`).


Как устроен Kafka-прокси: у брокера есть отдельный листенер `PLAINTEXT_PROXY`,
который «рекламируется» как `toxiproxy:19092`. Клиент, подключившийся через
прокси, получает из metadata адрес того же прокси — весь трафик идёт через
токсины. Без этого латентность применялась бы только к первому соединению.

## Горизонтальная масштабируемость

- Топик партиционирован по ключу (первичный ключ — id заказа): события одного
  заказа всегда в одной партиции, порядок их обработки сохраняется.
- Масштабирование: увеличить число партиций и поднять `cdc.concurrency`
  (потоков в консюмере) и/или запустить N инстансов консюмера в одной
  consumer group — Kafka распределит партиции между инстансами.
- ClickHouse переживает параллельные INSERT: запись идемпотентна по (id, lsn),
  а FINAL по максимуму ver не зависит от того, какой инстанс записал строку.
- Ограничение: порядок между разными id после расщепления партиций не
  гарантируется — для FINAL-чтения это некритично (побеждает максимальный LSN).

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

## GitLab CI

`.gitlab-ci.yml`: сборка образа тем же multi-stage Dockerfile, что и локально;
юнит-тесты выполняются внутри этапа сборки — один путь сборки для CI и локальной машины.
На бесплатном тарифе gitlab.com хватает 400 CI-минут/мес.
Интеграционные тесты — локально (docker-in-docker на шаред-раннерах недоступен).

## Структура репозитория

```
docker-compose.yml              весь стек одной командой
postgres/init.sql               схема shop.orders, REPLICA IDENTITY FULL, CDC-пользователь
clickhouse/init.sql             ReplacingMergeTree(ver=lsn) ORDER BY id, колонка deleted
connect/postgres-connector.json конфигурация Debezium-коннектора
consumer/                       Spring Boot консюмер (+ Dockerfile, тесты)
grafana/                        provisioning датасорсов и дашборда
prometheus/prometheus.yml       сбор метрик с consumer и kafka-exporter
toxiproxy/config.json           прокси clickhouse:18123 и kafka:19092 (upstream kafka:9093)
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
- состояние circuit breaker — `resilience4j_circuitbreaker_state` (включён `register-health-indicator`)

## Дальше (этапы из плана)

- [x] docker-compose со всем стеком
- [x] регистрация коннектора (snapshot.mode=initial)
- [x] консюмер с идемпотентной записью
- [x] DLQ-топик
- [x] Grafana-дашборд
- [x] хаос-тесты (kill консюмера, Toxiproxy)
- [x] README + CI
- [ ] батчирование записи в ClickHouse (ACK per batch) — следующий шаг оптимизации
