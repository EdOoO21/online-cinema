# Online Cinema: Event Streaming + Analytics Pipeline

Реализация домашнего задания №5: pipeline событий онлайн-кинотеатра на Go, Kafka, Schema Registry, ClickHouse, PostgreSQL, Grafana и MinIO.

## Что делает система

Сервис `movie-service` принимает события через HTTP API и публикует их в Kafka topic `movie-events` в формате Confluent Avro. Схема события хранится в `schemas/movie_event.avsc` и регистрируется в Schema Registry при старте сервиса.

ClickHouse читает topic напрямую через `Kafka Engine`, перекладывает события в постоянную `MergeTree` таблицу и хранит raw event stream. Отдельный `aggregation-service` читает raw events из ClickHouse, материализует дневные агрегаты в ClickHouse, идемпотентно сохраняет готовые метрики в PostgreSQL и экспортирует дневной JSON в MinIO по пути `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.json`.

Grafana поднимается с ClickHouse datasource и готовым dashboard `Online Cinema Analytics`.

## Архитектура кода

```text
cmd/cinema/main.go
internal/
  application/
    aggregation/
    movie/
  domain/
  infrastructure/
    clickhouse/
    httpapi/
    kafka/
    postgres/
    s3/
    schema/
  settings/
```

`main.go` собирает зависимости и прокидывает их в application layer через интерфейсы. Домен не знает о Kafka/Postgres/ClickHouse. Инфраструктурные пакеты реализуют интерфейсы приложения.

## Запуск

```bash
docker compose up --build
```

Основные адреса:

- Movie Service: `http://localhost:8080`
- Aggregation Service: `http://localhost:8082`
- Schema Registry: `http://localhost:8081`
- ClickHouse HTTP/native: `localhost:8123` / `localhost:9002`
- PostgreSQL: `localhost:5432`
- Grafana: `http://localhost:3000` (`admin/admin`)
- MinIO console: `http://localhost:9001` (`minioadmin/minioadmin`)

## API

Отправить событие:

```bash
curl -sS -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{
    "user_id": "user-001",
    "movie_id": "movie-001",
    "event_type": "VIEW_STARTED",
    "timestamp": "2026-05-03T12:00:00Z",
    "device_type": "DESKTOP",
    "session_id": "session-001",
    "progress_seconds": 0
  }'
```

Ручной пересчет агрегатов:

```bash
curl -sS -X POST 'http://localhost:8082/aggregate?date=2026-05-03'
```

Ручной экспорт в MinIO:

```bash
curl -sS -X POST 'http://localhost:8082/export?date=2026-05-03'
```

## Тесты

Обычные Go-проверки:

```bash
go test ./...
```

Полный интеграционный тест pipeline:

```bash
docker compose --profile test up --build --abort-on-container-exit --exit-code-from integration-test integration-test
```

Тест публикует уникальное событие через `movie-service` и проверяет, что оно появилось в `analytics.movie_events_raw` ClickHouse с корректными полями. Тест изолирован по `event_id`, поэтому его можно запускать многократно.

## Соответствие заданию

### 1-4 балла

- Avro-схема события: `schemas/movie_event.avsc`.
- Schema Registry: схема регистрируется при старте `movie-service` как subject `movie-events-value`, в лог пишутся `schema_id` и `version`.
- Kafka topic: `movie-events`, 3 partitions, `replication.factor=2`, `min.insync.replicas=1`.
- Ключ партиционирования: `user_id`, чтобы сохранить порядок событий одного пользователя внутри partition.
- Producer: HTTP API, JSON validation, Avro encoding, Kafka acks, retries/backoff, structured logs.
- Генератор: создает реалистичные цепочки `VIEW_STARTED -> VIEW_PAUSED -> VIEW_RESUMED -> VIEW_FINISHED`, progress не убывает.
- ClickHouse ingestion: `Kafka Engine` table, `MergeTree` raw table, `Materialized View`.
- Интеграционный тест: `tests/integration/pipeline_test.go`.

### 5-7 баллов

- Отдельный `aggregation-service`, не связанный с producer.
- Читает raw events из ClickHouse.
- Планировщик с env-настройкой `AGGREGATION_INTERVAL`.
- Ручной endpoint `/aggregate?date=YYYY-MM-DD`.
- Метрики: DAU, average watch seconds, top movies, view conversion, retention D1/D7.
- В ClickHouse используются `uniqExact`, `avgIf`, `countIf`, `row_number() over (...)`.
- Агрегаты материализуются в `daily_metrics`, `daily_top_movies`, `retention_cohorts`.
- PostgreSQL upsert идемпотентный по `(metric_date, metric_name, dimension_key)`.

### 8-10 баллов

- Grafana поднимается через compose, datasource ClickHouse provisioned.
- Dashboard использует агрегаты, включая retention cohort heatmap/table Day 0...Day 7.
- MinIO поднимается через compose.
- Экспорт дневных агрегатов в JSON: `daily/YYYY-MM-DD/aggregates.json`, повторный экспорт перезаписывает объект.
- Kafka кластер: 2 brokers, replication factor 2.
- Health checks настроены для Kafka, Schema Registry, ClickHouse, PostgreSQL, MinIO, Movie Service, Aggregation Service, Grafana.
