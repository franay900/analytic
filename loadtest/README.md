# Нагрузочное тестирование сервиса analytic

## Цель

Запустить нагрузочное тестирование HTTP API сервиса через `k6`.

## Эндпоинты

- `POST /ads/hourly` — вставка часовой статистики
- `GET /ads/stats?cabinet_id={id}` — получение агрегированной статистики по кабинету

## Как использовать

1. Запустите сервис вместе с ClickHouse и Kafka:

```bash
cd /Users/ilnur/dev/projects/analytic
docker compose up --build -d
```

2. Проверьте, что сервис доступен:

```bash
curl http://localhost:8080/health
```

3. Запустите тест `k6` локально, из корня проекта:

```bash
cd /Users/ilnur/dev/projects/analytic
k6 run loadtest/ads_hourly.js
```

Если `k6` не установлен, можно использовать Docker:

```bash
docker run --rm -i -v "$PWD/loadtest:/loadtest" -w /loadtest grafana/k6 run ads_hourly.js
```

4. При необходимости можно изменить адрес сервиса:

```bash
BASE_URL=http://localhost:8080 k6 run loadtest/ads_hourly.js
```

## Что тестируется

- параллельно выполняются `POST /ads/hourly` и `GET /ads/stats`
- нагрузка: 50 виртуальных пользователей на вставку и 10 на чтение
- длительность: 2 минуты
- пороговые значения:
  - 95-й процентиль < 800 мс
  - 99-й процентиль < 1200 мс
  - ошибка < 1%

## Варианты

- увеличьте `vus` и `duration` в `loadtest/ads_hourly.js` для более сильной нагрузки
- замените `constant-vus` на другие сценарии `ramping-vus` или `per-vu-iterations` при необходимости
