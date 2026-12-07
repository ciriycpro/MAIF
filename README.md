# MAIF — Multi-Agent Industrial Framework

**МАИФ — Мультиагентный индустриальный фреймворк.**

Открытый стандарт архитектуры индустриальных мультиагентных систем.

---

## Статус

- **Регистрация:** Роспатент, свидетельство о регистрации программы для ЭВМ № 2026611550 от 20 января 2026 года.
- **Правообладатель:** ООО «СИРИУС ПРО».
- **Лицензия:** Apache License 2.0.
- **Проект национального стандарта на основе МАИФ**: [pnst-industrial-mas](https://github.com/ciriycpro/pnst-industrial-mas) — первая редакция, публичное обсуждение.
  
## Назначение

Документ описывает требования к открытому стандарту индустриального мультиагентного слоя — рамки совместимости межагентного контура для систем разных вендоров, работающих с автономными агентами в индустриальной среде, включая объекты критической информационной инфраструктуры (КИИ).

## Структура репозитория

- [`/spec`](./spec) — спецификация стандарта.
- Корень репозитория — **рабочая реализация стандарта на Go** (модуль `github.com/ciriycpro/maif`, версия v0.3.2): ядро, биндинги A2A и MCP, адаптеры стека, стенд, тесты. Описание — ниже, в разделе «Реализация».
- [`/docs`](./docs) — статус компонентов, стек, замеры, отчёты и сырые данные.
- [`/reference`](./reference) — выборка исходного кода, депонированная в Роспатент, без изменений. Это отдельный Go-модуль, в сборку корневого модуля не входит.
- [`NOTICE`](./NOTICE) — атрибуция и сведения о регистрации.
- [`CONTRIBUTING.md`](./CONTRIBUTING.md) — порядок участия в развитии стандарта.
- [`LICENSE`](./LICENSE) — Apache License 2.0.

## Спецификация

Стандарт определяет шесть обязательных свойств реализаций индустриального мультиагентного слоя:

1. [Event-driven архитектура](./spec/01-event-driven.md)
2. [Типизированные контракты](./spec/02-typed-contracts.md)
3. [Малая связанность](./spec/03-loose-coupling.md)
4. [Human-in-the-loop в критических сценариях](./spec/04-human-in-the-loop.md)
5. [Сквозной аудит](./spec/05-end-to-end-audit.md)
6. [Суверенное исполнение](./spec/06-sovereign-execution.md)

Общее введение в стандарт и терминологию — в [`00-overview.md`](./spec/00-overview.md).

## Реализация

Версия **v0.3.3**. Интерфейсы депонированной выборки сохранены: сигнатуры не менялись, реализация добавлена поверх.

**Что работает** — подробно в [`docs/WHAT_WORKS.md`](./docs/WHAT_WORKS.md): 39 компонентов, у каждого статус и тест или замер, которым он подтверждён.

- Аукцион в ядре: закрытый, первой цены; полный цикл до подтверждения приёма задачи победителем; при молчании победителя задача уходит следующему по ставке; фильтр участников по heartbeat.
- A2A v1.0 на официальном SDK: JSON-RPC/SSE, REST, gRPC, TLS; карточка агента на `/.well-known/agent-card.json`; human-in-the-loop через `input-required`; трассировка W3C (`traceparent`) в вызовах; личность вызывающего по клиентскому сертификату (mTLS).
- MCP 2026-07-28 на официальном SDK, проверен двумя сторонними клиентами.
- Адаптеры на реальных сервисах: Kafka с транзакциями, RabbitMQ, NATS, PostgreSQL, Redis, MongoDB, Neo4j, Flink, Drools (KIE Server), Jaeger / Tempo / Zipkin; OPA — встроенный движок; Prometheus — клиент и эндпоинт `/metrics`; порт инференса для OpenAI-совместимого API.
- Сквозной сценарий: обнаружение агентов по карточкам → правило → аукцион по A2A с данными по MCP → утверждение оператором → транзакция Kafka → состояние.
- 106 тестов под `-race` на стенде с сервисами, все проходят.

**Замеры аукциона** — [`docs/AUCTION_OUTCOMES.md`](./docs/AUCTION_OUTCOMES.md) (исход каждого тендера, прогоны 07.12.2026) и [`docs/BENCHMARKS.md`](./docs/BENCHMARKS.md). Полный цикл, 4 участника, дедлайны: ставка 100 мс, подтверждение 50 мс, сквозной 190 мс. A2A по gRPC с MCP заранее и кешем, 200 тендеров в секунду и пачки по 50: из 48 000 тендеров все 48 000 подтверждены победителем за 200 мс, p99 до 135 мс. При 2000 тендеров в секунду на одной машине результат нестабилен: в 13 запусках из 20 подтверждены все 2000. Замер на одной машине через loopback; межузловой стенд — следующий шаг.

**Что пока интерфейс и что остаётся** — в конце [`docs/WHAT_WORKS.md`](./docs/WHAT_WORKS.md) и в [`docs/BACKLOG.md`](./docs/BACKLOG.md).

### Запуск

**Требования:**
- Go **1.26+**: модуль требует 1.26, проверено на 1.27.3. При `GOTOOLCHAIN=auto` нужный тулчейн подтянется сам.
- gcc: Kafka-клиент собирается с cgo, librdkafka встроен.
- Docker с Compose v2 — для сервисов.
- Для подготовки: JDK 11+ (сборка kjar Drools) и `curl`.

**1. Тесты без инфраструктуры.** Интеграционные тесты пропускаются, остальные — юнит-тесты, моки и встроенные NATS, OPA, Prometheus:

```bash
go test -race ./...
```

**2. Сервисы стека** — Kafka, PostgreSQL, Redis, RabbitMQ, MongoDB (replica set), Neo4j, Flink (JobManager, TaskManager, SQL Gateway), Jaeger, Tempo, Zipkin и KIE Server:

```bash
scripts/prepare-compose.sh
```

```bash
docker compose up -d
```

```bash
scripts/kie-deploy.sh
```

`prepare-compose.sh` один раз скачивает Kafka-коннектор Flink и собирает kjar правил Drools. `kie-deploy.sh` разворачивает контейнер правил `setpoint`, когда KIE Server уже поднят (около 30 с после `up`).

Эта последовательность проверена на чистом клоне (Docker 29.9.3, Compose v5.7.1): 13 контейнеров, затем 101 тест PASS, 0 SKIP (`docs/build_logs/v0.3.2/go_test_race_compose.txt`).

**3. Все тесты на реальных сервисах:**

```bash
. scripts/test-env.sh && go test -race ./...
```

**4. Сквозной сценарий** (одна команда). Шаги: AgentCard → OPA → аукцион по A2A с MCP и инференсом → HITL input-required → транзакция Kafka → PostgreSQL + Redis + Neo4j + MongoDB → OTel и Prometheus:

```bash
go run ./cmd/maif-e2e -neo4j neo4j://localhost:7687 -neo4j-password maif-test-pass -mongo 'mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
```

Без флагов `-neo4j` и `-mongo` графовый и документный бэкенды работают на моках в памяти. Kafka, PostgreSQL и Redis берутся по адресам compose по умолчанию.

**5. Бенчмарк аукциона** (v3.2: две точки окончания — «выбран победитель» и «победитель подтвердил приём задачи»; транспорты A и C — A2A JSON-RPC и gRPC, с TLS и без, C+MCP, «MCP заранее + кеш»; сценарии S1–S8; около 15 мин):

```bash
go run ./coordination/bench -mode matrix -n 2000 -rate 200 -out bench
```

Результаты пишутся в `bench.json` и `bench.md`. Отдельные режимы (`docs/REPORT_v3.2.md`): `-mode ackgrid` — подбор дедлайна подтверждения; `-mode cold` — S9, первый тендер в новом процессе (200 перезапусков); `-mode outage` — S10, перезапуск участника; `-mode dead` — S11, мёртвый агент и фильтр по heartbeat. `-ack 0` — поведение v3 (без подтверждения приёма).

**6. Тест LLM** — только под тегом `llm`, нужен свой ключ OpenAI-совместимого API через переменные окружения. Ключ нигде не сохраняется:

```bash
MAIF_LLM_BASE_URL=https://api.deepseek.com MAIF_LLM_MODEL=deepseek-chat MAIF_LLM_API_KEY=<ваш ключ> go test -tags llm -run LLM -v ./inference/
```

### Пакеты

| Пакет | Содержимое |
|---|---|
| `agent`, `messaging`, `state`, `coordination`, `streaming`, `orchestration`, `resilience`, `otel` | пакеты депонированной выборки: интерфейсы сохранены, реализации доработаны |
| `a2a` | биндинг **A2A v1.0** (официальный SDK `a2a-go/v2` v2.9.0): JSON-RPC/SSE, REST, gRPC, совместимость v0.3, AgentCard на `/.well-known/agent-card.json`, реестр, HITL input-required, транспорт аукциона |
| `mcp`, `cmd/maif-mcp` | биндинг **MCP 2026-07-28** (официальный `go-sdk` v1.8.0, Streamable HTTP): инструменты ядра, клиент агентов, идемпотентность `_meta`, `Prefetcher` (MCP заранее + кеш) |
| `inference` | порт инференса, адаптер OpenAI-совместимого API (vLLM, Ollama, облако), мок |
| `rules`, `rules/opa`, `rules/drools` | порт правил; OPA (встроенный rego); Drools (KIE Server REST), kjar в `rules/drools/kjar` |
| `messaging/rabbitmq`, `messaging/nats` | шины RabbitMQ, NATS JetStream; Kafka — транзакции (`KafkaBus.Transact`) |
| `state/{postgres,redis,neo4j,mongo}` | бэкенды состояния; `state.MultiBackend` — PostgreSQL + Redis (write-through) + Neo4j + MongoDB |
| `streaming/engine`, `streaming/flink` | исполнитель окон на Go (эквивалент Kafka Streams), клиент Flink REST / SQL Gateway |
| `metrics` | Prometheus `/metrics`, `agent.MetricsCollector` |
| `e2e`, `cmd/maif-e2e` | сквозной сценарий |
| `coordination/bench` | бенчмарк аукциона |
| `example`, `cmd/maif-example` | пример на ядре |

### Документы

- [`docs/WHAT_WORKS.md`](./docs/WHAT_WORKS.md) — статус компонентов, полный цикл аукциона, следующие шаги.
- [`docs/AUCTION_OUTCOMES.md`](./docs/AUCTION_OUTCOMES.md) — исходы тендеров: подтверждено за 200 мс, позже, тайм-аут; по настройкам и сценариям.
- [`docs/BENCHMARKS.md`](./docs/BENCHMARKS.md) — цифры замеров с источниками, стенд, ограничения.
- [`docs/CHANGELOG.md`](./docs/CHANGELOG.md) — что было в депонированной выборке и что добавлено в v0.3.2 и v0.3.3.
- [`docs/STACK.md`](./docs/STACK.md) — компонент → адаптер → сервис или мок → тест.
- [`docs/REPORT_v3.md`](./docs/REPORT_v3.md) — отчёт v3: A2A, MCP, аукцион по транспортам, стек, сквозной сценарий.
- [`docs/REPORT_v3.2.md`](./docs/REPORT_v3.2.md) — отчёт v3.2: полный цикл аукциона, холодное соединение и обрыв, фильтр по heartbeat, описание стенда.
- [`docs/BACKLOG.md`](./docs/BACKLOG.md) — следующие шаги.
- [`docs/build_logs/`](./docs/build_logs) — сырые данные замеров и логи тестов.

## Совместимость и адаптация существующих систем

Стандарт не требует переписывания существующих индустриальных систем. Интеграция с легаси-системами (АСУ ТП, ОЗП, корпоративные шины) выполняется через адаптеры по паттерну миграции, аналогичному внедрению OPC UA.

## Участие

Открыто для технических дискуссий на рабочих встречах по техническим вопросам. Порядок участия — в [`CONTRIBUTING.md`](./CONTRIBUTING.md).
