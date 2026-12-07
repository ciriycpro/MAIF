# МАИФ: что работает, что интерфейс, что остаётся

Статусы по 39 строкам таблицы: **Работает** — 33 (из них 4 — юнит-тесты, внешний сервис не нужен; 1 — встроенный движок), **Интерфейс** — 5, **Не сделано** — 1.

Версия v0.3.3 (состояние на 07.12.2026, время тихоокеанское). Статус определялся по коду и тестам. Цифры — из прогонов 07.12.2026 (`AUCTION_OUTCOMES.md`, `BENCHMARKS.md`), время — в мс. Тесты на стенде compose: 106 тестов верхнего уровня под `-race`, все PASS (`build_logs/v0.3.3/go_test_race_compose.txt`).

| Компонент | Статус | Чем подтверждено | Цифра | Следующий шаг |
|---|---|---|---|---|
| **Аукцион в ядре** | | | | |
| `SealedBidAuctioneer` (`Auctioneer`), `AuctionBasedMechanism.Coordinate` | Работает | `coordination/auction_test.go` (20 тестов), `a2a/TestAuctionOverA2A`, сценарии S1–S11 | S1 p99 5,2–17,3 | — |
| Пустые ставки, все молчат, равные ставки, ограничения задачи, допуск по возможностям | Работает (юнит-тесты, без внешнего сервиса) | `TestAuction_EmptyBids`, `_AllSilent`, `_EqualBids`, `_TaskConstraints`, `_Eligibility` — транспорт in-process | — | B-3 |
| Молчащий участник (дедлайн ставки) | Работает | `TestAuction_OneSilent`; S2, S4, S8 | S2 p99 104,3–106,6 | — |
| Выбор победителя, критерии `MinAmount` / `MaxQuality` / `MinDuration` | Работает | `TestAuction_ConfigurableDeadlinesAndCriterion`, `_InvalidWinner`; S1–S8 | — | — |
| Подтверждение приёма победителем (`maif.award` / `maif.award_ack`) | Работает | `TestFullCycleWinnerAcks`, `a2a/TestFullCycleOverA2A` (JSON-RPC и gRPC, ± TLS); S1–S11 | дедлайны 100 / 50 / 190 | — |
| Следующий победитель при молчании или отказе | Работает | `TestFullCycleSilentWinnerFallsBackToNext`, `_NobodyAcksWithinDeadline`, `_FallbackNoWinner`; S7 | S7 p99 55,6–56,8 | — |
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
| JSON-RPC + SSE, gRPC, REST, TLS | Работает | `TestClientServer_JSONRPC_GRPC_REST`, `_TLS`, `_Concurrent`, `TestStreaming_SSE_and_GRPC`, `TestConformance_V1_JSONRPC`, `_V03_JSONSchema`; бенчмарк v3.2 | S1 p99 5,2–17,3 | — |
| HITL через `input-required`, отмена задачи | Работает | `TestHITL_InputRequired`, `TestHITL_CancelTask`, e2e | — | — |
| Контекст вызова: `traceparent` / `tracestate` (W3C) в заголовках HTTP и metadata gRPC; личность вызывающего из клиентского сертификата при mTLS (`PeerFromContext`); сверка `maif.type` с `data.kind` | Работает | `TestTraceparentReachesHandlers`, `TestMTLSPeerIdentity`, `TestNoPeerWithoutClientCert`, `TestMetaTypeChecked` — JSON-RPC и gRPC, loopback | S1 p99 6,0–7,8 | B-3 |
| Push-уведомления, подпись карточки, OAuth2, сверка личности с реестром и правами, персистентный task store | Не сделано | — | — | B-5 |
| **MCP 2026-07-28** (go-sdk v1.8.0) | | | | |
| Инструменты ядра (`cmd/maif-mcp`), клиент агентов, сторонние клиенты | Работает | `TestClientServer_ToolsListAndCall`, `TestErrorsAndTimeouts`, `TestThirdPartyClient_mcpgo`, MCP Inspector CLI 2.16.0 (`build_logs/v3/mcp_inspector_*`); S1 `+mcp` | S1 p99 35,2 / 38,0 (TLS) | B-2 |
| Идемпотентность вызова | Работает | `TestIdempotencyMeta` | — | — |
| `Prefetcher` («MCP заранее + кеш») | Работает | `TestPrefetcher_TimerAndEvent`; S3, S6 | S3 p99 41,7–64,4 (JSON-RPC); gRPC + кеш: 48 000 из 48 000 за 200 | B-2 |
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
| `cmd/maif-e2e` и бенчмарк `coordination/bench` | Работает | `TestEndToEnd`, `build_logs/v3.2/compose_maif_e2e.json` (Kafka, PostgreSQL, Redis, Neo4j, MongoDB — реальные; инференс — мок, трассировка — в stdout); `build_logs/v0.3.3/bench_*.json` | рабочая настройка: 48 000 из 48 000 подтверждены за 200 | B-3 |

## Полный цикл аукциона

- **Полный цикл.** Время от объявления тендера до подтверждения приёма задачи победителем (`maif.award_ack` по A2A).
- **Дедлайны.** Ставка — 100, подтверждение — 50, сквозной дедлайн — 190, тендер — 150.
- **Прогоны 07.12.2026.** 2000 тендеров на ячейку, 4 участника; транспорты JSON-RPC и gRPC, с TLS и без, с MCP в каждой ставке и с «MCP заранее + кеш»; S9 и S10 — по 200 повторов. Каждый тендер записан с исходом. Стенд: одна ВМ, 4 vCPU, Xeon 2,10 ГГц, loopback.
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
- **Рабочая настройка — A2A по gRPC, MCP заранее с кешем** (с TLS и без; S1–S4, S7, S8; 200 тендеров/с и пачки по 50): 48 000 тендеров, все 48 000 подтверждены за 200, без исполнителя — 0, сбоев — 0; p99 до 135,4, max до 139,6.
- **Все 180 000 тендеров основного прогона.** Подтверждено за 200 — 151 725; позже 200 — 18; без исполнителя — 28 242 (нет ставок в срок — 8 809, нет подтверждения до дедлайна — 19 433); сбой — 15. Тендеры без исполнителя:
  - S5 — 18 000 из 18 000: ставка 300 мс больше сквозного дедлайна 190;
  - S6 на JSON-RPC — 9 282 из 12 000;
  - S3 и S4 с MCP в каждой ставке — 960 из 8 000;
  - остальные сценарии — 0.
- **S6, 2000 тендеров/с.** На одной машине с 4 vCPU результат меняется от запуска к запуску на всех сетевых транспортах. gRPC (с MCP-кешем и без, с TLS и без): в 13 запусках из 20 подтверждены все 2000 за 200; в остальных 7 — от 852 до 1 990, часть тендеров без исполнителя. JSON-RPC: от 364 до 1 993 из 2000 (с учётом прогона 30.11.2026).
- **Цифры, p99** (основной прогон, сетевые транспорты без MCP).
  - S1 — 5,2–17,3;
  - S1 с MCP в каждой ставке — 35,2–38,0;
  - S2 — 104,3–106,6;
  - S7 — 55,6–56,8;
  - S8 — 134,7–135,9 при max 183,6;
  - S11 — p50 1,8–2,1 против 101,7–101,8 без фильтра.
- **Фильтр по heartbeat.** Агент считается мёртвым после порога (по умолчанию 15 с = три пропущенных heartbeat по 5 с). До истечения порога он остаётся «молчащим» участником, как в S2.
- **Условия.** Одна машина, loopback, аукционист и участники в одном процессе. Межузловой стенд — следующий шаг (B-3).

## Что остаётся написать

- **B-2.** MCP в аукционе при 50 и более одновременных тендерах. Зачем: S3 и S6 в режиме «MCP в каждой ставке»; политика устаревания кеша в режиме «MCP заранее + кеш». Зависит от B-3.
- **B-3.** Межузловой стенд и протокол испытаний. Зачем: сетевая задержка, участники на других хостах, больше 4 участников. Зависит от стенда.
- **B-4.** Flink: задания через REST (jar), checkpoint/savepoint, exactly-once приёмник Kafka, Flink в сквозном сценарии. Drools: сборка kjar через Maven.
- **B-5.** A2A: push-уведомления, подпись карточки, OAuth2, сверка личности вызывающего с реестром и правами (личность из сертификата обработчик уже получает), персистентный task store.
- **B-6.** HITL: персистентность запросов, реализация `ApprovalNotifier`, синхронизация истечения запроса со статусом A2A-задачи.
- **B-7.** Решение по ADR-0014 (клиент Kafka franz-go). Зависит от решения архитектора.
- **B-8.** Документация для депонирования новой версии МАИФ.
- **Механизмы координации.** Contract Net (`ContractNetMechanism`, `ContractManager`), рыночный, голосование (`VotingProtocol`); переговоры и разрешение конфликтов (`Negotiate`, `ResolveConflict`).
- **Реализации интерфейсов.** `agent.Registry` и `agent.AgentFactory`; `Checkpointer` для `StateGraph`.
- **Отдельные сервисы вместо встроенных.** NATS-сервер и OPA-сервер отдельными контейнерами, сервер Prometheus со сбором с `/metrics`. Зависит от стенда.
- **Наблюдаемость.** Переход с Zipkin-экспортёра OTel на OTLP (экспортёр снимается апстримом в 2027); реальные коллекторы и модель в сквозном сценарии.
- **S6.** 2000 тендеров/с на одной машине с 4 vCPU — предел стенда: результат нестабилен и на JSON-RPC, и на gRPC; перемер на межузловом стенде (B-3).
