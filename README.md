# GoFlow

GoFlow — мини-оркестратор DAG-задач (упрощённая версия Airflow) на Go.

## Почему этот проект для портфолио

- Реальный orchestration-сценарий: зависимости между задачами, очереди и конкурентное выполнение.
- Практика отказоустойчивости: retry/backoff, timeout, финализация run при частичных сбоях.
- Полноценный backend-пайплайн: API, БД, миграции, фоновые сервисы, контейнеризация.
- Чёткая демонстрация архитектурного мышления, а не только CRUD.

## Что умеет

- CRUD пайплайнов
- CRUD задач внутри пайплайна (`http` или `shell`) с зависимостями (`deps[]`)
- Запуск пайплайна с созданием `run_id`
- Планировщик, который находит готовые ноды DAG и ставит их в Redis-очередь
- Пул воркеров, выполняющих задачи с timeout, retry и exponential backoff
- Статусы задач: `pending`, `queued`, `running`, `success`, `failed`, `skipped`
- Логи выполнения по каждой задаче
- REST API + Swagger
- Простая веб-панель + SSE live-обновления
- `/health` и `/metrics`

## Стек

- Go 1.22+
- `chi` (HTTP)
- PostgreSQL
- Redis (очередь)
- SQL-миграции (формат `golang-migrate`)
- Docker Compose

## Архитектура

- `api`: REST, Swagger, dashboard, SSE
- `scheduler`: периодически сканирует `run_tasks` и ставит готовые задачи в очередь
- `worker`: забирает задачи из очереди и выполняет их

Сообщение в очереди:

```json
{"run_id":"...","task_id":"..."}
```

## Быстрый старт

```bash
docker compose up --build
```

После запуска:

- API: `http://localhost:8080`
- Swagger: `http://localhost:8080/swagger`
- Dashboard: `http://localhost:8080/ui/index.html`
- Metrics: `http://localhost:8080/metrics`

## Примеры API

Создать пайплайн:

```bash
curl -X POST http://localhost:8080/pipelines \
  -H 'Content-Type: application/json' \
  -d '{"name":"demo-pipeline"}'
```

Создать `shell`-задачу:

```bash
curl -X POST http://localhost:8080/pipelines/<pipeline_id>/tasks \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"hello",
    "type":"shell",
    "payload":{"cmd":"echo","args":["hello"]},
    "max_attempts":3,
    "timeout_seconds":20,
    "deps":[]
  }'
```

Создать `http`-задачу, зависящую от предыдущей:

```bash
curl -X POST http://localhost:8080/pipelines/<pipeline_id>/tasks \
  -H 'Content-Type: application/json' \
  -d '{
    "name":"http-call",
    "type":"http",
    "payload":{"url":"https://httpbin.org/get","method":"GET"},
    "max_attempts":2,
    "timeout_seconds":15,
    "deps":["<hello_task_id>"]
  }'
```

Запустить run:

```bash
curl -X POST http://localhost:8080/pipelines/<pipeline_id>/runs
```

Проверить статус run и задачи:

```bash
curl http://localhost:8080/runs/<run_id>
curl http://localhost:8080/runs/<run_id>/tasks
curl http://localhost:8080/runs/<run_id>/tasks/<task_id>/logs?limit=200
```

## Миграции

Миграции находятся в `/migrations`:

- `000001_init.up.sql`
- `000001_init.down.sql`

`docker compose` применяет миграции автоматически через контейнер `migrate/migrate`.

## Локальный запуск без Docker

Требования:

- поднятые PostgreSQL и Redis
- применённые миграции

Запуск в отдельных терминалах:

```bash
go run ./cmd/api
go run ./cmd/scheduler
go run ./cmd/worker
```

## Поведение системы

- Если попытки исчерпаны, задача получает `failed`.
- Задачи, зависящие от `failed/skipped`, получают `skipped`.
- Финализация run выполняется планировщиком:
  - `success` — если нет проваленных задач
  - `failed` — если есть хотя бы одна `failed` и активных задач больше нет

## Какие инженерные задачи решены

- Детерминированное планирование DAG: задача попадает в очередь только когда все `deps` в `success`.
- Защита от гонок на запуске: перевод `pending -> queued -> running` через условные SQL-апдейты.
- Разделение ответственности сервисов: API, scheduler и worker независимы и масштабируются отдельно.
- Устойчивое исполнение: ошибки задачи не валят run мгновенно, а учитывают лимит попыток и backoff.
- Наблюдаемость: логи задач, статус каждого узла DAG, SSE-стрим прогресса, `health/metrics`.

## Roadmap v2

- Cron/расписания для автозапуска пайплайнов.
- Пауза/возобновление/cancel run.
- Ограничения конкурентности по пайплайну и по типу задач.
- Dead letter queue для окончательно проваленных задач.
- Версионирование пайплайнов и immutable snapshot конфигурации в момент запуска.
- UI-конструктор DAG (граф + визуальные зависимости).
- WebSocket-канал событий и история событий run.
- RBAC и multi-tenant режим.
