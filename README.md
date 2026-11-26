# D4 Hub — OPC UA aggregation hub (heterogeneous PLCs → unified model → MQTT + Grafana)

Демо-решение уровня IIoT/MES-моста: несколько **разнородных** OPC UA-серверов
(разные вендоры, разные схемы адресации) сводятся к **единой модели тегов**,
затем данные идут в MQTT и time-series БД, а визуализируются в Grafana.

> Референсная архитектура на основе реального опыта интеграции 40+ сторонних
> контроллеров. Все данные и «ПЛК» здесь — **симуляция**, без отраслевых
> заказчиков и реальных объектов.

## Что демонстрирует

- **Гетерогенность → единый namespace.** 3 сервера с разной раскладкой узлов
  (`Device/Pump_01/Flow_l_h`, плоские теги `P2_FLOW`, вложенные объекты
  `Area3/Compressor_1/DischargePressure`) маппятся в один вид
  `lineX/equip/param`.
- **Агрегация без привязки к вендору.** Хаб читает по browse-path, а не по
  NodeId — устойчиво к разным индексам namespace.
- **Готовый конвейер данных:** OPC UA → нормализация → MQTT (`plant/#`) +
  PostgreSQL → Grafana.
- **Отказоустойчивость:** реконнект к ПЛК/БД/MQTT, качество (`Good/Bad`).
- **Runnable одной командой** (Docker Compose), без реального железа.

## Архитектура

```mermaid
flowchart LR
    subgraph PLC["Simulated PLCs (OPC UA servers)"]
        A["plc_a<br/>Device/Pump_01/*"]
        B["plc_b<br/>flat tags P2_*"]
        C["plc_c<br/>nested Area3/*"]
    end

    HUB["D4 Hub<br/>asyncua client<br/>polling + normalize"]

    A -->|OPC UA| HUB
    B -->|OPC UA| HUB
    C -->|OPC UA| HUB

    HUB -->|"MQTT plant/#"| MQTT["Mosquitto"]
    HUB -->|SQL insert| DB["PostgreSQL<br/>measurements"]
    DB --> GRAF["Grafana<br/>dashboard d4hub"]

    MQTT -.optional consumers.-> EXT["MES / IIoT / alerting"]
```

Подробнее — [`docs/architecture.md`](docs/architecture.md).

## Быстрый старт

Требуется Docker Desktop (движок запущен).

```powershell
docker compose up -d --build
docker compose ps
```

Открыть Grafana: <http://localhost:3000> → дашборд **D4 Hub — Plant Overview**
(анонимный доступ включён, логин не нужен).

Остановить:

```powershell
docker compose down          # сохранить данные
docker compose down -v       # удалить тома (БД)
```

## Сервисы и порты

| Сервис | Порт (host) | Назначение |
|---|---|---|
| grafana | 3000 | Дашборд `d4hub` |
| opcua plc_a / b / c | 4841 / 4842 / 4843 | Симулированные ПЛК |
| mqtt (mosquitto) | 1884 | Брокер, топики `plant/#` (host-порт 1884 — чтобы не конфликтовать с локальным MQTT на 1883) |
| postgres | 5432 | БД `plant` (user/pass: `plant`) |

## Единая модель данных

Unified tag: `line<area>/<equipment>/<param>`, например:

| Источник (path на ПЛК) | Unified tag | MQTT |
|---|---|---|
| `plc_a: Device/Pump_01/Flow_l_h` | `line1/pump1/flow` | `plant/line1/pump1/flow` |
| `plc_b: PLC_B/P2_FLOW` | `line2/pump2/flow` | `plant/line2/pump2/flow` |
| `plc_c: Area3/Compressor_1/DischargePressure` | `line3/compressor1/discharge_pressure` | `plant/line3/compressor1/discharge_pressure` |

MQTT payload:

```json
{"tag": "line1/pump1/flow", "source": "plc_a", "value": 12.4, "quality": "Good", "ts": "2026-11-26T10:00:00+00:00"}
```

## Как добавить ПЛК или тег

1. Симулятор: добавить узел в `sim/configs/plc_*.yaml` (`path`, `type`, `sim`).
2. Хаб: добавить маппинг `{unified, path}` в `hub/config.yaml` к нужному
   `server`.
3. Перезапустить: `docker compose up -d --build`.

Хаб не требователен к схеме узлов — важен только путь (browse-path) и тип.

## Структура репозитория

```
D4HUB/
├─ docker-compose.yml
├─ sim/            # симулированные OPC UA-серверы + сценарии (plc_a/b/c)
├─ hub/            # агрегатор: OPC UA → MQTT + Postgres (config.yaml — маппинг)
├─ db/init.sql     # схема measurements (+ view)
├─ mosquitto/      # конфиг брокера
├─ grafana/        # provisioning datasource/dashboard + d4hub.json
└─ docs/           # архитектура и решения
```

## Дальнейшее развитие (roadmap)

- [ ] OPC UA **subscriptions** вместо polling (меньше нагрузка/латентность).
- [ ] OPC UA **security**: сертификаты, Sign & Encrypt, роли.
- [ ] Модель **ISA-95** (Equipment/Line hierarchy) и MES-коннектор.
- [ ] Хранение в **TimescaleDB/InfluxDB**, retention и downsampling.
- [ ] Алармы (ISA 18.2) и уведомления (Telegram/email).
- [ ] Метрики хаба (Prometheus) + health-эндпоинт.

## Диагностика (Troubleshooting)

- **Порт 1883 занят** локальным Mosquitto (частый случай на рабочих ПК):
  host-порт брокера вынесен на **1884**. Проверка: `netstat -ano | findstr :1883`.
- **`localhost` «висит» на части портов** (IPv6 `::1` перехватывается системным
  листенером): обращайтесь по `127.0.0.1` — Grafana: `http://127.0.0.1:3000`.
- **Быстрая проверка пайплайна:**
  - БД: `docker compose exec -T db psql -U plant -d plant -c "select count(*), count(distinct tag) from measurements;"`
  - MQTT: любой клиент на `127.0.0.1:1884`, топик `plant/#`.
  - Grafana health датасорса: `GET /api/datasources/uid/plantdb/health`.

## Лицензия

MIT (демо-код). Данные симулированы, реальные объекты и заказчики не
используются.
