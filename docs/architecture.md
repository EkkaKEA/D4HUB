# Architecture — D4 Hub

## Контекст

Задача — показать паттерн интеграции **разнородного парка ПЛК** в единый
информационный контур (IIoT/MES-мост) без привязки к одному вендору. В основе —
реальный опыт сведения 40+ сторонних контроллеров. Здесь всё симулировано.

## Компоненты

```mermaid
flowchart TB
    subgraph Sources
        A["plc_a<br/>hierarchical"]
        B["plc_b<br/>flat tags"]
        C["plc_c<br/>nested objects"]
    end

    subgraph HubProcess["hub (python)"]
        POLL["poller<br/>read by browse-path"]
        NORM["normalizer<br/>-> unified tag"]
        FAN["fan-out"]
    end

    A --> POLL
    B --> POLL
    C --> POLL
    POLL --> NORM --> FAN
    FAN --> MQ["MQTT publish plant/#"]
    FAN --> SQL["SQL batch insert"]

    MSSQL[("PostgreSQL<br/>measurements")] --- SQL
    GRAF["Grafana"] --- MSSQL
```

## Поток данных

```mermaid
sequenceDiagram
    participant H as Hub
    participant P as PLC (OPC UA)
    participant M as MQTT
    participant D as Postgres
    participant G as Grafana

    loop every poll_interval
        H->>P: read_data_value(node by browse-path)
        P-->>H: value + SourceTimestamp + StatusCode
        H->>H: normalize to unified tag / quality
        H->>M: publish plant/<tag> (JSON)
        H->>D: INSERT measurements(...)
    end
    G->>D: SELECT ... $__timeFilter
```

## Ключевые решения

| Решение | Почему |
|---|---|
| **Адресация по browse-path, не по NodeId** | Namespace-индексы на разных серверах различаются; путь читаемее и переносимее. |
| **Polling (а не subscriptions)** | Проще, наглядно для демо; subscriptions — в roadmap. |
| **Единый namespace `line/equip/param`** | Скрывает вендорские различия от потребителей (MES, дашборды, аналитика). |
| **Двойная публикация: MQTT + SQL** | MQTT — реальное время и внешние консьюмеры; SQL — история и Grafana. |
| **Реконнект на каждом цикле** | Устойчивость к падению ПЛК/БД/брокера без перезапуска хаба. |
| **Postgres вместо Timescale** | Меньше зависимостей для запуска; view `latest_measurements` закрывает базовые нужды. |

## Модель данных

```mermaid
erDiagram
    MEASUREMENTS {
        timestamptz ts
        text tag
        text source
        double value_double
        boolean value_bool
        text quality
    }
```

- `tag` — unified-имя (`line1/pump1/flow`).
- `source` — id сервера (`plc_a`), трассируемость до источника.
- `value_double` — числовые; `value_bool` — дискретные (взаимоисключающие).
- `quality` — `Good`/`Bad` из OPC UA StatusCode.

## Границы и упрощения демо

- Нет аутентификации OPC UA (NoSecurity) — учебно.
- Нет backpressure/буферизации при недоступности БД (пишем только текущий батч).
- Один хаб-процесс; в проде — очередь (Kafka/NATS) и горизонтальное
  масштабирование.
- Симуляция процесса (sine/walk/square) вместо реальных сигналов.
