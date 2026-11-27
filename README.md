# Task Tracker — SIS #2: реализация протокола

Учебный проект KBTU, курс Backend for Highloaded Environment. Задание SIS #2: реализовать интерфейс
сервиса на протоколе, выбранном в SIS #1, с идемпотентностью, таймаутами и ретраями, и измерить
результат относительно REST/JSON baseline. Реализация на **Go** (язык согласован с преподавателем).
Дизайн SIS #1: пользователь создаёт, изменяет и удаляет свои задачи (статусы `planned`, `in_progress`,
`completed`), сортирует их по приоритету или дате; 2 000 RPS, 1 млн пользователей, p99 < 100 мс, 99,9%.

Подробные результаты и разбор запросов — [docs/results.md](docs/results.md), журнал оптимизаций —
[loadtest/k6/results/tuning-log.md](loadtest/k6/results/tuning-log.md), решения — [docs/adr](docs/adr),
вопросы к защите — [docs/defense-notes.md](docs/defense-notes.md).

## Требование → цель → получено

Зачётные прогоны `load.js` (REST) и `grpc-load.js`: 10 минут на 2 000 RPS, данные 1 000 000 × 10 задач,
`CACHE_ENABLED=true`, без fault injection. Машина: Ryzen 5 4600H (6 ядер), k6 и весь стек на ней же.

| ID | Требование | Цель | Получено | Выполнено |
|---|---|---|---|---|
| NFR-1 | Пиковая нагрузка | 2 000 RPS (≥ 1 960) | REST 1 907, gRPC 1 844 RPS | нет |
| NFR-2 | Чтение / запись | 80% / 20%, 80% записи — создание | 80,0% / 20,0%, создание 80,0% | да |
| NFR-3 | Пользователи | 1 000 000 | 1 000 000 × 10 задач, выбор равномерно из всего диапазона | да |
| NFR-4 | Латентность | p99 < 100 мс | REST 464 мс, gRPC 943 мс; **на 1 000 RPS — 18,8 мс** | нет (на 2 000 RPS) |
| NFR-5 | Доступность | ошибок < 0,1% | REST 19,1%, gRPC 0,26%; на 1 000 RPS — 0% | нет (на 2 000 RPS) |
| NFR-6 | Согласованность | read-your-writes для автора | `TestReadYourWrites` проходит | да |
| NFR-7 | Масштабирование | N экземпляров за балансировщиком, primary/replica | 3 × task-service за nginx (L7), streaming replica | да |

**Цель 2 000 RPS на этой машине не достигнута.** Максимум, при котором выполняются и p99 < 100 мс, и
доля ошибок < 0,1%, — **1 000 RPS** (stress.js). Узкое место — CPU одной машины с 6 ядрами: на
2 000 RPS контейнеры занимают ~830% из 1 200%, на 3 000+ упираются в потолок ~1 000%, и до 3,75
ядра из них забирает сам генератор нагрузки k6. Запросы к БД выполняются за 0,1–0,3 мс по индексам
(`EXPLAIN ANALYZE` — [docs/results.md §4](docs/results.md#4-explain-analyze-по-каждому-запросу)).
Доказательства и путь к этому выводу — [docs/results.md §3.3](docs/results.md#33-stressjs--точка-отказа).

## Архитектура

```mermaid
flowchart LR
    client["Клиент / k6"]
    gw["API Gateway<br/>MOCK: опущен"]
    nginx["nginx (L7)<br/>REST :8080 · gRPC :9090 (grpc_pass)"]
    subgraph svc["task-service × 3"]
        rest["REST :8080<br/>JWT middleware"]
        grpcs["gRPC :9090<br/>JWT interceptor"]
        core["task.Service"]
        cache["read-through cache"]
    end
    auth["auth-сервис<br/>MOCK: cmd/devtoken"]
    redis[("Redis 7")]
    pgp[("PostgreSQL 16 primary<br/>запись")]
    pgr[("PostgreSQL 16 replica<br/>чтение, streaming")]

    client -. "целевая архитектура" .-> gw
    client --> nginx
    nginx --> rest & grpcs
    rest --> core
    grpcs --> core
    core --> cache
    cache --> redis
    cache -- "промах" --> pgr
    cache -- "окно read-your-writes" --> pgp
    core -- "запись" --> pgp
    pgp -- "WAL" --> pgr
    auth -. "JWT (HS256)" .-> client
```

## Быстрый старт

```bash
cp .env.example .env
docker compose up -d --build          # postgres + replica, redis, nginx, task-service × 3
go run ./cmd/seed                     # 1 000 000 пользователей × 10 задач (~3,5 мин на SSD)
make prewarm                          # загрузить рабочий набор в shared_buffers
export JWT_SECRET=change-me-dev-secret
TOKEN=$(go run ./cmd/devtoken -user 42)
```

REST:

```bash
curl -s -X POST localhost:8080/v1/tasks -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: $(uuidgen)" -d '{"title":"report","priority":3}'
curl -s "localhost:8080/v1/tasks?sort=priority&limit=50" -H "Authorization: Bearer $TOKEN"
curl -s localhost:8080/v1/tasks/415 -H "Authorization: Bearer $TOKEN"
curl -s -X PATCH localhost:8080/v1/tasks/415 -H "Authorization: Bearer $TOKEN" \
  -H 'If-Match: "1"' -d '{"status":"completed"}'
curl -s -X DELETE localhost:8080/v1/tasks/415 -H "Authorization: Bearer $TOKEN"
```

gRPC (reflection включён):

```bash
grpcurl -plaintext -H "authorization: Bearer $TOKEN" localhost:9090 list
grpcurl -plaintext -H "authorization: Bearer $TOKEN" \
  -d '{"sort_by":"SORT_BY_PRIORITY","page_size":50}' localhost:9090 tasktracker.v1.TaskService/ListTasks
grpcurl -plaintext -H "authorization: Bearer $TOKEN" \
  -d "{\"title\":\"report\",\"priority\":3,\"idempotency_key\":\"$(uuidgen)\"}" \
  localhost:9090 tasktracker.v1.TaskService/CreateTask
```

## Выбор протокола

gRPC (HTTP/2 + Protocol Buffers) — для внутреннего API task-service, REST/JSON — для браузеров и как
baseline. Оба транспорта вызывают один `task.Service`, поэтому сравнение отличается только
транспортом и форматом. Причины: компактный бинарный формат и мультиплексирование HTTP/2 под бюджет
p99; дедлайны в протоколе (`grpc-timeout`), которые распространяются до Redis и PostgreSQL;
декларативные ретраи (service config); строгий контракт `.proto`. WebSocket не нужен: нет
real-time push, всё request/response. Компромиссы: из браузера нужен gRPC-Web или REST, отладка
через `grpcurl`, HTTP/2 нужно балансировать на L7. Подробно — [ADR 0001](docs/adr/0001-protocol.md).

## Идемпотентность, таймауты, ретраи

### Идемпотентность

| Операция | Механизм |
|---|---|
| CreateTask | обязательный `idempotency_key` / `Idempotency-Key` (UUID); `INSERT … ON CONFLICT (user_id, client_request_id) DO NOTHING`; если вставки не было — `SELECT` по ключу и сравнение `request_hash` (sha256 тела): совпал — та же задача (REST 200 вместо 201), не совпал — INVALID_ARGUMENT / 422 |
| UpdateTask | оптимистичная блокировка `WHERE … AND version = $3`; повтор уже применённого — ABORTED / 412; **не ретраится автоматически** |
| DeleteTask | soft delete; повторное удаление — успех (204 / Empty) |
| GetTask, ListTasks | только чтение |

### Бюджет таймаутов (от SLO p99 < 100 мс)

| Звено | Таймаут | Где |
|---|---|---|
| клиент → task-service | 100 мс на вызов (gRPC deadline) | `cmd/bench`, тесты |
| серверный дедлайн REST | 100 мс, `context.WithTimeout(r.Context(), …)` | `httpserver.withTimeout` |
| task-service → Redis | 20 мс, но не больше остатка дедлайна | `cache.redisCtx` |
| task-service → PostgreSQL | ctx запроса + `statement_timeout` 80 мс; истёкший ctx — запрос не начинается | `taskrepo.NewPool`, `checkDeadline` |
| `http.Server` | `ReadHeaderTimeout` 2 с, `Read/WriteTimeout` 5 с, `IdleTimeout` 90 с | `httpserver.NewServer` |

При дедлайне pgx отправляет серверу cancel request, соединение остаётся в пуле
(`CancelRequestContextWatcherHandler`). По умолчанию pgx закрывал соединение, и под нагрузкой это
давало спираль переподключений — см. [tuning-log, шаг 4](loadtest/k6/results/tuning-log.md).

### Ретраи

| | gRPC | REST |
|---|---|---|
| где | service config `taskclient.ServiceConfig` | `taskclient.DoREST` |
| попыток | 3 | 3 |
| backoff | 20 мс → 200 мс, ×2, jitter grpc-go | 20 мс → 200 мс, ×2, full jitter |
| на что | только `UNAVAILABLE` | только 503 и сетевые ошибки |
| какие методы | Get, List, Create (тот же ключ), Delete | то же; PATCH — никогда |

`DEADLINE_EXCEEDED` не ретраится: время уже потрачено. Fault injection (`internal/fault`):
`FAULT_UNAVAILABLE_RATE`, `FAULT_AFTER_COMMIT_RATE` (задача записана, ответ подменён на UNAVAILABLE),
`FAULT_DELAY_MS`.

### CreateTask: обрыв ответа после commit и ретрай

```mermaid
sequenceDiagram
    participant C as Клиент
    participant S as task-service
    participant DB as PostgreSQL primary
    participant R as Redis
    C->>S: CreateTask(key=K, body)
    S->>DB: INSERT … ON CONFLICT DO NOTHING
    DB-->>S: строка (commit)
    S-xC: UNAVAILABLE (ответ потерян)
    Note over C: ретрай через 20 мс ± jitter, тот же K
    C->>S: CreateTask(key=K, body)
    S->>DB: INSERT … ON CONFLICT DO NOTHING
    DB-->>S: 0 строк (конфликт uq_tasks_idem)
    S->>DB: SELECT по (user_id, K), сравнить request_hash
    DB-->>S: та же задача
    S->>R: INCR u:{uid}:ver, SET u:{uid}:rw (5 с)
    S-->>C: Task (REST: 200 вместо 201)
```

### ListTasks через read-through кэш

```mermaid
sequenceDiagram
    participant S as task-service
    participant R as Redis
    participant Rep as replica
    participant P as primary
    S->>R: MGET u:{uid}:ver, u:{uid}:rw
    R-->>S: ver=7, rw=нет
    S->>R: GET u:{uid}:v7:list:{hash}
    alt попадание
        R-->>S: protobuf-байты
    else промах
        R-->>S: nil
        Note over S: singleflight: один загрузчик на ключ
        alt rw-флаг есть (автор недавно писал)
            S->>P: qListByPriority
        else
            S->>Rep: qListByPriority
        end
        S->>R: SET … TTL 10 мин ± 15%
    end
```

### Дедлайн и ретрай при UNAVAILABLE

```mermaid
sequenceDiagram
    participant C as gRPC-клиент
    participant S as task-service
    participant R as Redis
    participant DB as PostgreSQL
    C->>S: GetTask, grpc-timeout=100ms
    S-->>C: UNAVAILABLE
    Note over C: retryPolicy: попытка 2 через 20 мс ± jitter, внутри того же дедлайна
    C->>S: GetTask, осталось ~75 мс
    S->>R: MGET (ctx: min(20 мс, остаток))
    R-->>S: промах
    S->>DB: SELECT (ctx запроса, statement_timeout 80 мс)
    DB-->>S: строка
    S-->>C: Task
    Note over C,S: если дедлайн истёк — DEADLINE_EXCEEDED, без ретрая, запрос к БД не начинается
```

## Результаты измерений

**Бенчмарк gRPC vs REST** (`cmd/bench`: HdrHistogram, payload `proto.Size` vs длина JSON и
JSON+gzip, ретраи) реализован, но **по решению автора не запускался**, поэтому цифр нет. Запуск:
`./bench/run-all.sh`, результат — `bench/results/results.md`.

## Нагрузочное тестирование (k6)

Таблица NFR — в начале README. Полные данные — [docs/results.md](docs/results.md).

**Модель нагрузки** (SIS #1): `GET /v1/tasks?sort=priority&limit=50` 56%, `GET /v1/tasks/{id}` 24%,
`POST /v1/tasks` 16% (новый `Idempotency-Key`), `PATCH` 3% (`If-Match`), `DELETE` 1%. Пользователь
выбирается равномерно из 1 000 000, JWT подписывает сам k6 (HS256, `k6/crypto`). GET берёт
детерминированные id сидинга (задачи пользователя u — id `(u−1)·10+1 … u·10`). PATCH и DELETE
работают с задачами, которые этот VU создал сам: их версия известна, засеянные задачи не удаляются.
PATCH с 412 — ожидаемая гонка версий, считается отдельно.

**Почему arrival-rate.** При `constant-vus` медленный сервер сам снижает частоту запросов, и тест
прячет деградацию (coordinated omission). `constant-arrival-rate` / `ramping-arrival-rate` держат
заданный RPS; нехватка VU видна как `dropped_iterations`.

**Данные:** 10 000 000 задач, 4,27 ГБ с индексами; объём за 1–3 года из SIS #1 (терабайты) на
ноутбуке не воспроизводится, тестируется полный объём пользователей и стартовый объём задач.

**stress.js — точка отказа:**

| RPS | 500 | 1 000 | 2 000 | 3 000 | 4 000 | 6 000 |
|---|---:|---:|---:|---:|---:|---:|
| p99, мс | 12,5 | 18,8 | 145 | 386 | 456 | 1 008 |
| ошибок | 0% | 0% | 0,45% | 13,1% | 24,8% | 28,7% |

```mermaid
xychart-beta
    title "stress.js: p99 по ступеням (SLO = 100 мс)"
    x-axis "RPS" [500, 1000, 2000, 3000, 4000, 6000]
    y-axis "p99, мс" 0 --> 1100
    bar [12.5, 18.8, 145, 386, 456, 1008]
    line [100, 100, 100, 100, 100, 100]
```

SLO нарушается между 1 000 и 2 000 RPS, причина — насыщение CPU машины (k6 и стек на одних ядрах).

**spike.js:** 500 → 4 000 RPS за 10 с → обратно. На всплеске p99 347 мс и 5,2% ошибок, в первые
40 с после спада разбирается очередь (p99 364 мс), дальше p99 11 мс и 0 ошибок: **восстановление
≤ 40 с**.

**Конфигурация машины:** Ryzen 5 4600H 6C/12T, 19,4 ГБ, Docker Desktop WSL2 (12 CPU, 9,4 ГБ),
NVMe SSD; 3 × task-service; образы grafana/k6:2.3.0, postgres:16-alpine, redis:7-alpine,
nginx:1.28-alpine.

**Журнал оптимизаций** ([полностью](loadtest/k6/results/tuning-log.md)): на HDD (5400 rpm, fsync
96 мс) запись не укладывалась в бюджет ни при каких настройках → прогрев буферов и редкие чекпоинты
починили чтение → диск Docker временно перенесён на SSD (fsync 4,5 мс) → найдена и исправлена
ошибка: pgx закрывал соединение на каждом дедлайне (46 280 сессий за прогон, ошибки 65,9% → 19,1%)
→ вся база в буферах реплики. Пороги, RPS и объём данных не менялись.

**Выводы.** Запросы к БД не являются узким местом: каждый идёт по индексу и выполняется за доли
миллисекунды из буферов, списки не сортируются, keyset-пагинация стоит одинаково на любой странице.
Наибольший выигрыш дали работа с памятью (буферы, прогрев) и исправление обработки дедлайнов в pgx.
Цель 2 000 RPS упирается в CPU одной машины, на которой k6 конкурирует со стеком. Следующий шаг —
вынести k6 на отдельную машину или дать стеку больше ядер.

## Что замокано и как было бы в продакшене

| Компонент | Статус | В продакшене |
|---|---|---|
| task-service | реально | — |
| PostgreSQL primary + replica | **реально** (streaming replication, `pg_basebackup`, hot standby) | несколько реплик, мониторинг лага |
| User / auth-сервис | MOCK: `cmd/devtoken`, k6 подписывает JWT сам | отдельный сервис, пароли в argon2id/bcrypt, короткие access-токены, RS256/EdDSA |
| API Gateway | MOCK / опущен: клиент идёт в nginx → task-service | TLS, проверка JWT, rate limiting, маршрутизация |
| транспорт между сервисами | plaintext внутри docker-сети | TLS / mTLS |

В коде моки помечены `// MOCK:`.

## Design decisions (отклонения от доски SIS #1)

| На доске SIS #1 | В реализации | Почему |
|---|---|---|
| В задаче нет приоритета | Поле `priority` (0–3) | Функциональное требование «сортировка по приоритету» |
| `GET /api/v1/task` с телом | `GET /v1/tasks?status=&sort=` | Тело у GET не поддерживается клиентами и прокси |
| `DELETE /api/v1/task/{task_ids}` | `DELETE /v1/tasks/{id}` | Один ресурс — один путь; пакетное удаление вне scope |
| Пути в единственном числе | `/v1/tasks` | Конвенция REST |
| `POST /task` возвращает только `task_id` | 201 + задача целиком | Клиенту сразу нужны `version`, `created_at`, `status` |
| Read-реплики (MOCK по SPEC §4) | Настоящая streaming-реплика в docker-compose | По просьбе автора: eventual consistency и read-your-writes проверяются на реальном лаге |

## Структура репозитория и запуск

```
cmd/task-service      REST :8080 + gRPC :9090
cmd/devtoken          dev-JWT (MOCK auth)
cmd/seed              1 000 000 × 10 задач через COPY
cmd/bench, benchreport  бенчмарк gRPC vs REST (не запускался)
internal/apperr       доменные ошибки и единый маппинг gRPC/HTTP
internal/model        домен, валидация, курсор
internal/repository/task   pgx, SQL-константы (queries.go)
internal/repository/cache  read-through кэш в Redis
internal/service/task      сервисный слой; service/auth — JWT
internal/transport/{grpcserver,httpserver}
internal/fault        fault injection
internal/client/taskclient  gRPC service config и REST-клиент с ретраями
migrations/           goose
deploy/               nginx.conf, скрипты primary/replica, prewarm
loadtest/k6/          smoke, load, grpc-load, stress, spike; results/
docs/                 ADR, results.md, defense-notes.md, explain-analyze.txt
```

```bash
make gen                    # код из .proto (сгенерированный код закоммичен в gen/)
go build ./... && go test -race ./...     # интеграционные тесты на testcontainers
make k6-smoke && make k6-load && make k6-grpc && make k6-stress && make k6-spike
```

Дашборд k6 во время прогона — http://localhost:5665, HTML-отчёты — `loadtest/k6/results/`.

## Использование AI

TODO(автор): 2–3 предложения своими словами — где и как использовался AI (генерация кода и
конфигурации по спецификации, тесты, сценарии нагрузки, анализ результатов) и что вы проверили
и доработали сами.
