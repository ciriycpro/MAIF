# МАИФ: что работает, что интерфейс, что остаётся

Статусы по 38 строкам таблицы: **Работает** — 32 (из них 4 — юнит-тесты, внешний сервис не нужен; 1 — встроенный движок), **Интерфейс** — 5, **Не сделано** — 1.

Версия v0.3.2 (состояние на 30.11.2026). Статус определялся по коду и тестам. Цифры — из `BENCHMARKS.md`, время — в мс. Тесты на стенде compose: 101 тест верхнего уровня под `-race`, все PASS (`build_logs/v0.3.2/go_test_race_compose.txt`).

| Компонент | Статус | Чем подтверждено | Цифра | Следующий шаг |
|---|---|---|---|---|
| **Аукцион в ядре** | | | | |
| `SealedBidAuctioneer` (`Auctioneer`), `AuctionBasedMechanism.Coordinate` | Работает | `coordination/auction_test.go` (20 тестов), `a2a/TestAuctionOverA2A`, сценарии S1–S11 | S1 p99 5,1–8,1 | — |
| Пустые ставки, все молчат, равные ставки, ограничения задачи, допуск по возможностям | Работает (юнит-тесты, без внешнего сервиса) | `TestAuction_EmptyBids`, `_AllSilent`, `_EqualBids`, `_TaskConstraints`, `_Eligibility` — транспорт in-process | — | B-3 |
| Молчащий участник (дедлайн ставки) | Работает | `TestAuction_OneSilent`; S2, S4, S8 | S2 p99 103,6–105,1 | — |
| Выбор победителя, критерии `MinAmount` / `MaxQuality` / `MinDuration` | Работает | `TestAuction_ConfigurableDeadlinesAndCriterion`, `_InvalidWinner`; S1–S8 | — | — |
| Подтверждение приёма победителем (`maif.award` / `maif.award_ack`) | Работает | `TestFullCycleWinnerAcks`, `a2a/TestFullCycleOverA2A` (JSON-RPC и gRPC, ± TLS); S1–S11 | дедлайны 100 / 50 / 190 | — |
| Следующий победитель при молчании или отказе | Работает | `TestFullCycleSilentWinnerFallsBackToNext`, `_NobodyAcksWithinDeadline`, `_FallbackNoWinner`; S7 | S7 p99 56,2–62,2 | — |
| Фильтр участников по heartbeat (`SetLiveness`, `Directory.Alive`) | Работает | `TestLivenessFilter`, `a2a/TestHeartbeatFilter`; S11 | p50 1,8–2,1 против 101,7 без фильтра; действует после порога heartbeat (по умолчанию 15 с) | — |
| Прогрев, keep-alive, повтор при обрыве (`Warm`, `KeepAlive`, `RetryOnConnError`) | Работает | `a2a/TestPingWarm`; S9, S10 | — | — |
| Транспорт ставок gRPC ядра (`transport_grpc.go`) | Работает | `TestAuction_GRPC` (loopback) | — | — |
| `AllocateTasks` (серия тендеров, `AllocationPlan`) | Работает (юнит-тесты, без внешнего сервиса) | `TestAuction_AllocateTasks` — транспорт in-process | — | — |
| `Mechanism.Negotiate`, `ResolveConflict` | Интерфейс | у аукциона возвращают `ErrNotSupported` | — | следующий шаг |
| `ContractNetMechanism` / `ContractManager`, `MarketBasedMechanism`, `VotingBasedMechanism` / `VotingProtocol` | Интерфейс | только типы | — | следующий шаг |
| **Типы координации** | | | | |
| `Task`, `Bid`, `Proposal`, `Agreement`, `CoordinationResult`, `MechanismMetrics` | Работает | используются в аукционе (S1–S11) | — | — |
| `Conflict`, `Resolution`, `ResolutionAction`, `Decision`, `Vote`, `VotingResult` | Интерфейс | только типы, в аукционе не используются | — | следующий шаг |
| **Агенты и контракт** | | | | |
| `agent.Agent` + `BaseAgent` (жизненный цикл, health-check, DI) | Работает (юнит-тесты, без внешнего сервиса) | `TestRegression01_*`, `TestRegression12_StopNotStartedHangs`, `TestRegression10_DependencyInjection` — зависимости в тесте | — | — |
| `AgentCard` ↔ карточка A2A v1.0 | Работает | `TestCard_WellKnownAndDiscovery`, `TestMapping_*`, e2e | — | — |
| Реестр `a2a.Directory` (= `agent.A2ARegistry`) с heartbeat | Работает | `TestCard_WellKnownAndDiscovery`, `TestHeartbeatFilter`, e2e, S11 | — | — |
| `agent.Registry`, `agent.AgentFactory` | Интерфейс | реализации нет | — | следующий шаг |
| **A2A v1.0** (a2a-go/v2 v2.9.0) | | | | |
| JSON-RPC + SSE, gRPC, REST, TLS | Работает | `TestClientServer_JSONRPC_GRPC_REST`, `_TLS`, `_Concurrent`, `TestStreaming_SSE_and_GRPC`, `TestConformance_V1_JSONRPC`, `_V03_JSONSchema`; бенчмарк v3.2 | S1 p99 5,1–7,2 | — |
| HITL через `input-required`, отмена задачи | Работает | `TestHITL_InputRequired`, `TestHITL_CancelTask`, e2e | — | — |
| Push-уведомления, подпись карточки, OAuth2/mTLS, персистентный task store | Не сделано | — | — | B-5 |
| **MCP 2026-07-28** (go-sdk v1.8.0) | | | | |
| Инструменты ядра (`cmd/maif-mcp`), клиент агентов, сторонние клиенты | Работает | `TestClientServer_ToolsListAndCall`, `TestErrorsAndTimeouts`, `TestThirdPartyClient_mcpgo`, MCP Inspector CLI 2.16.0 (`build_logs/v3/mcp_inspector_*`); S1 `+mcp` | S1 p99 49,7 / 30,4 (TLS) | B-2 |
| Идемпотентность вызова | Работает | `TestIdempotencyMeta` | — | — |
| `Prefetcher` («MCP заранее + кеш») | Работает | `TestPrefetcher_TimerAndEvent`; S3, S6 | S6 p99 40,1 / 104,4 (TLS); S3 32,1 / 37,7 | B-2 |
| **HITL и оркестрация** | | | | |
| `HumanInTheLoop`: запрос, утверждение оператором, тайм-аут, отмена | Работает | `TestRegression06`, `06b`, `06c`, `07`, e2e (с Kafka и PostgreSQL) | — | — |
| `ApprovalNotifier`, персистентность HITL | Интерфейс | только интерфейс уведомителя; состояние — в памяти | — | B-6 |
| `StateGraph`; `Checkpointer` | Работает (юнит-тесты, без внешнего сервиса) | `TestRegression04_RetryIgnoresMaxRetries`, `TestRegression05_ZeroTimeoutImmediateDeadline` — граф в памяти; `Checkpointer` — интерфейс без реализации | — | следующий шаг |
| `CircuitBreaker` | Работает | `TestRegression08b`, `_08c`; `TestLLM_CircuitBreaker` на реальном API | — | — |
| **Шины и состояние** | | | | |
| Kafka 3.7.0: шина, транзакции, `read_committed` | Работает | `TestKafka_Contract`, `TestKafkaIntegration`, `TestKafka_Transactions`, e2e | — | B-7 |
| RabbitMQ 3.12.1 | Работает | `TestRabbitMQ_Contract` | — | — |
| NATS 2.15.3 (JetStream) | Работает | `TestNATS_Contract` — настоящий nats-server, запускается внутри теста; отдельным контейнером не поднимался | — | — |
| PostgreSQL 16, Redis 7, Neo4j 5.26, MongoDB 8.0, `MultiBackend` | Работает | `TestPostgres_Contract`, `TestRedis_Contract`, `TestNeo4j_Contract`, `TestMongo_Contract`, `TestMultiBackend_PostgresRedis`, e2e | — | — |
| **Потоки и правила** | | | | |
| Flink 1.20.3 (REST JobManager, SQL Gateway); исполнитель окон на Go | Работает | `TestFlinkReal_TumblingWindowOverKafka`, `TestKafkaStreamsEquivalent` | — | — |
| OPA 1.23 (Rego) | Работает (встроенный движок) | `TestOPA_Policy`, e2e — настоящий движок OPA с политикой Rego, подключён как библиотека; отдельным сервисом не поднимался | — | — |
| Drools / KIE Server 7.61.0 | Работает | `TestKIEReal_Setpoint` | — | — |
| **Инференс, наблюдаемость, сквозной сценарий** | | | | |
| Порт `inference.Engine`, OpenAI-совместимый адаптер; мок | Работает | `TestLLM_*` (тег `llm`, 7 тестов, вне общего счёта 100) на DeepSeek API — прогон v3, код порта с тех пор не менялся; `build_logs/v3/llm_results.json`. Мок — `TestOpenAI_Mock`; в сквозном сценарии инференс идёт через мок | — | — |
| OTel → Jaeger 2.23 / Tempo 3.1 / Zipkin 3.6; Prometheus | Работает | `TestCollector_Jaeger`, `_Tempo`, `_Zipkin`; `TestPrometheusEndpoint` (эндпоинт `/metrics`, без сервера Prometheus) | — | — |
| `cmd/maif-e2e` и бенчмарк `coordination/bench` | Работает | `TestEndToEnd`, `build_logs/v3.2/compose_maif_e2e.json` (Kafka, PostgreSQL, Redis, Neo4j, MongoDB — реальные; инференс — мок, трассировка — в stdout); `bench_*_v3.2.json` | 0 из 107 200 дольше 200 | B-3 |

## Полный цикл аукциона

- **Полный цикл.** Время от объявления тендера до подтверждения приёма задачи победителем (`maif.award_ack` по A2A).
- **Дедлайны.** Ставка — 100, подтверждение — 50, сквозной дедлайн — 190, тендер — 150.
- **Прогон.** v3.2: 2000 тендеров на сценарий, 4 участника, транспорты JSON-RPC и gRPC, с TLS и без; S9 и S10 — по 200 повторов. Стенд: одна ВМ, 4 vCPU, Xeon 2,10 ГГц, loopback.
- **Сценарии.**
  - S1 — все отвечают;
  - S2 — один участник молчит;
  - S3 — 50 тендеров одновременно;
  - S4 — 50 тендеров одновременно, один молчит;
  - S5 — ставка 300 мс, больше сквозного дедлайна;
  - S6 — 2000 тендеров/с;
  - S7 — победитель не подтвердил, задача уходит следующему;
  - S8 — один молчит, подтверждение 30 мс;
  - S9 — первый тендер в новом процессе (холодное соединение);
  - S10 — обрыв соединения с участником;
  - S11 — мёртвый агент, тендер с фильтром по heartbeat.
- **Цифры, p99.**
  - S1 — 5,1–8,1;
  - S1 с MCP в каждой ставке — 49,7;
  - S2 — 103,6–105,1;
  - S7 — 56,2–62,2;
  - S8 — 144,0 при max 191,1;
  - S11 — p50 1,8–2,1 против 101,7 без фильтра.
- **0 из 107 200 тендеров дольше 200.** Включены:
  - S1–S4, S7, S8 на шести транспортах — 72 000;
  - S2 и S11 в прогоне `dead` — 32 000;
  - S10 — 1600 и S9 — 1600.

  Исключены:
  - S5 — ставка 300 мс больше сквозного дедлайна;
  - S6 целиком;
  - режим «MCP в каждой ставке»;
  - транспорт in-process.

  Состав расписан в `BENCHMARKS.md`.
- **Исход тендеров внутри 107 200.** 4 тендера закрыты без исполнителя (S8, «MCP заранее + кеш» с TLS). В 45 тендерах задача досталась не лучшей ставке, а следующей: 3 в S8 с TLS и 42 в S10 до включения повтора при обрыве; после включения — 0.
- **Фильтр по heartbeat.** Агент считается мёртвым после порога (по умолчанию 15 с = три пропущенных heartbeat по 5 с). До истечения порога он остаётся «молчащим» участником, как в S2.
- **Условия.** Одна машина, loopback, аукционист и участники в одном процессе. Межузловой стенд — следующий шаг (B-3).

## Что остаётся написать

- **B-2.** MCP в аукционе при 50 и более одновременных тендерах. Зачем: S3 и S6 в режиме «MCP в каждой ставке»; политика устаревания кеша в режиме «MCP заранее + кеш». Зависит от B-3.
- **B-3.** Межузловой стенд и протокол испытаний. Зачем: сетевая задержка, участники на других хостах, больше 4 участников. Зависит от стенда.
- **B-4.** Flink: задания через REST (jar), checkpoint/savepoint, exactly-once приёмник Kafka, Flink в сквозном сценарии. Drools: сборка kjar через Maven.
- **B-5.** A2A: push-уведомления, подпись карточки, OAuth2/mTLS, персистентный task store.
- **B-6.** HITL: персистентность запросов, реализация `ApprovalNotifier`, синхронизация истечения запроса со статусом A2A-задачи.
- **B-7.** Решение по ADR-0014 (клиент Kafka franz-go). Зависит от решения архитектора.
- **B-8.** Документация для депонирования новой версии МАИФ.
- **Механизмы координации.** Contract Net (`ContractNetMechanism`, `ContractManager`), рыночный, голосование (`VotingProtocol`); переговоры и разрешение конфликтов (`Negotiate`, `ResolveConflict`).
- **Реализации интерфейсов.** `agent.Registry` и `agent.AgentFactory`; `Checkpointer` для `StateGraph`.
- **Отдельные сервисы вместо встроенных.** NATS-сервер и OPA-сервер отдельными контейнерами, сервер Prometheus со сбором с `/metrics`. Зависит от стенда.
- **Наблюдаемость.** Переход с Zipkin-экспортёра OTel на OTLP (экспортёр снимается апстримом в 2027); реальные коллекторы и модель в сквозном сценарии.
- **S6 по JSON-RPC.** 2000 тендеров/с на одной машине с 4 vCPU — предел стенда для JSON-RPC (gRPC проходит); перемер на межузловом стенде (B-3).
