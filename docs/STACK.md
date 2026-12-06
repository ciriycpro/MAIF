# Стек МАИФ: компонент → адаптер → реальный сервис / мок → тест

Состояние на 27.11.2026. Все 17 компонентов из описания депоната проверены на **реальном** сервисе или встроенной библиотеке: последний прогон `go test -race ./...` на стенде дал 90 тестов, 0 SKIP, 0 FAIL. Лог — `docs/build_logs/v3/go_test_race.txt`.

Обновление v3.2 (30.11.2026): на стенде compose — 100 тестов, 0 SKIP, 0 FAIL; лог — `docs/build_logs/v3.2/compose_go_test_race.txt`. Адаптеры стека относительно v3 не менялись; в `a2a` стало 16 тестов.

Релиз v0.3.2: 101 тест, 0 SKIP, 0 FAIL; лог — `docs/build_logs/v0.3.2/go_test_race_compose.txt`.

Тесты помечены как **интеграционные**, если идут против сервиса и включаются переменной окружения, иначе пропускаются. Набор переменных — `scripts/test-env.sh`, сервисы — `docker-compose.yml`. Моки остаются в обычных тестах, чтобы `go test ./...` работал без инфраструктуры.

| Компонент | Интерфейс МАИФ | Адаптер (пакет) | Реальный сервис на стенде | Мок (обычные тесты) | Тест на реальном сервисе | Переменная |
|---|---|---|---|---|---|---|
| Kafka (+ транзакции) | `messaging.MessageBus`, `KafkaBus.Transact` | `messaging` (confluent-kafka-go v2.5.0) | Kafka 3.7.0 (KRaft) | — | `TestKafka_Contract`, `TestKafkaIntegration`, `TestKafka_Transactions` | `MAIF_KAFKA_BROKERS` |
| RabbitMQ | `messaging.MessageBus` | `messaging/rabbitmq` (amqp091-go v1.9) | RabbitMQ 3.12.1 | — | `TestRabbitMQ_Contract` | `MAIF_AMQP_URL` |
| NATS | `messaging.MessageBus` | `messaging/nats` (nats.go v1.56, JetStream) | nats-server 2.15.3 (встроенный в тест, реальный сервер) | — | `TestNATS_Contract` | — |
| PostgreSQL | `state.StateManager` (+Transaction, Watch) | `state/postgres` (pgx v5.13) | PostgreSQL 16.15 | — | `TestPostgres_Contract` | `MAIF_PG_DSN` |
| Redis | кеш `MultiBackendManager` | `state/redis` (go-redis v9.24) | Redis 7.0.15 | — | `TestRedis_Contract`, `TestMultiBackend_PostgresRedis` | `MAIF_REDIS_ADDR` |
| Neo4j | `Graph()` бэкенд | `state/neo4j` (neo4j-go-driver v5.28) | Neo4j 5.26.34 Community | `state.Memory` | `TestNeo4j_Contract` (включая связи графа `Relate`), e2e | `MAIF_NEO4J_URI`, `_USER`, `_PASSWORD` |
| MongoDB | `Document()` бэкенд | `state/mongo` (mongo-driver v2.10) | MongoDB 8.0.38, replica set `rs0` (транзакции, change streams) | `state.Memory` | `TestMongo_Contract`, e2e | `MAIF_MONGO_URI` |
| MultiBackendManager | `state.MultiBackendManager` | `state.MultiBackend` | PostgreSQL + Redis + Neo4j + MongoDB | `state.Memory` ×4 | `TestMultiBackend_PostgresRedis`, `TestEndToEnd` | см. выше |
| Flink | `streaming.Stream` / пайплайн | `streaming/flink` (REST JobManager, SQL Gateway), `streaming/engine` | Flink 1.20.3 (JobManager, TaskManager, SQL Gateway) + `flink-sql-connector-kafka` 3.3.0-1.20 | мок REST | `TestFlinkReal_TumblingWindowOverKafka`: окна Flink совпали с `streaming/engine` | `MAIF_FLINK_JM`, `MAIF_FLINK_GW` (+`MAIF_FLINK_KAFKA_BROKERS`) |
| Kafka Streams | `streaming` | `streaming/engine` (эквивалент на Go: BusSource → окно → BusSink) | Kafka 3.7.0 | — | `TestKafkaStreamsEquivalent` | `MAIF_KAFKA_BROKERS` |
| OPA | `rules.Engine` | `rules/opa` (opa/v1/rego v1.23) | встроенный движок OPA, настоящая политика Rego | — | `TestOPA_Policy`, e2e | — |
| Drools | `rules.Engine` | `rules/drools` (KIE Server REST) | KIE Server 7.61.0.Final, контейнер `setpoint` из kjar `rules/drools/kjar` | мок KIE REST | `TestKIEReal_Setpoint` | `MAIF_KIE_URL`, `_USER`, `_PASSWORD` |
| LLM / SLM / VLM / CLIP | `inference.Engine` | `inference` (OpenAI-совместимый API) | DeepSeek API (`deepseek-chat` → `deepseek-flash`) | мок OpenAI-API | `TestLLM_*` (тег `llm`) | `MAIF_LLM_BASE_URL`, `_MODEL`, `_API_KEY` |
| Prometheus | метрики, `agent.MetricsCollector` | `metrics` (client_golang v1.25) | реальный клиент, эндпоинт `/metrics` | — | `TestPrometheusEndpoint` | — |
| Jaeger | `otel` | OTLP/gRPC | Jaeger v2.23.0 | мок OTLP-коллектор | `TestCollector_Jaeger`: трасса найдена через `/api/v3/traces/{id}` | `MAIF_JAEGER_OTLP`, `MAIF_JAEGER_QUERY` |
| Tempo | `otel` | OTLP/HTTP | Grafana Tempo 3.1.1 | мок OTLP-коллектор | `TestCollector_Tempo`: `/api/v2/traces/{id}` | `MAIF_TEMPO_OTLP_HTTP`, `MAIF_TEMPO_QUERY` |
| Zipkin | `otel` | Zipkin v2 JSON | Zipkin 3.6.1 | мок Zipkin | `TestCollector_Zipkin`: `/api/v2/trace/{id}` | `MAIF_ZIPKIN_URL` |
| A2A | `A2AEnvelope`, `AgentCard`, `A2ARegistry` | `a2a` (a2a-go/v2 v2.9.0) | протокол A2A v1.0 (+v0.3) | — | 16 тестов (в v3 — 13), конформанс | — |
| MCP | — | `mcp` (go-sdk v1.8.0) | протокол MCP 2026-07-28; сторонние клиенты mcp-go v1.6.0, MCP Inspector CLI 2.16.0 | — | 5 тестов | — |

Как сервисы запускались на стенде. Docker-демона в песочнице нет, поэтому сервисы шли тремя способами:
- PostgreSQL, Redis и RabbitMQ — из пакетов Ubuntu;
- Kafka и Flink — из дистрибутивов Apache;
- MongoDB, Neo4j, Jaeger, Tempo, Zipkin и KIE Server — из официальных образов Docker Hub: файловая система образа выгружена через `crane export` и запущена через `chroot`.

Для воспроизведения — `docker-compose.yml` с теми же версиями образов. Он **проверен**: на стенде поднят Docker 29.9.3 (Compose v5.7.1). Последовательность на чистом клоне ветки — `scripts/prepare-compose.sh` → `docker compose up -d` (13 контейнеров, все running, MongoDB healthy) → `scripts/kie-deploy.sh` → `. scripts/test-env.sh && go test -race ./...`. Результат: 90 тестов PASS, 0 SKIP, 0 FAIL; `go run ./cmd/maif-e2e …` из README — успешно. Логи: `docs/build_logs/v3/compose_go_test_race.txt`, `compose_maif_e2e.json`.
