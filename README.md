# Сервис асинхронного процессинга платежей

## Запуск

```bash
docker compose --profile demo up --build -d
```

Поднимаются `postgres`, `rabbitmq`, `migrations`, `api`, `outbox-relay`, `consumer`; профиль `demo`
добавляет `webhook-receiver` — тестовый приёмник webhook. Переменные окружения и значения по
умолчанию — в [.env.example](.env.example).

| Адрес | Что там |
|---|---|
| http://localhost:8000/docs | Swagger UI |
| http://localhost:15672 | Панель RabbitMQ (`payments` / `payments`) |
| http://localhost:8080/received | Webhook, полученные демо-приёмником |

Остановка: `docker compose --profile demo down`.

## Примеры

Все запросы требуют заголовок `X-API-Key` (по умолчанию `change-me`).

### Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: change-me" \
  -H "Idempotency-Key: order-1" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "150.50",
        "currency": "RUB",
        "description": "Order 1",
        "metadata": {"order_id": 1},
        "webhook_url": "http://webhook-receiver:8080/ok"
      }'
```

```http
HTTP/1.1 202 Accepted

{"payment_id": "b33f5c02-335f-47ad-bd58-2b312d644a61", "status": "pending",
 "created_at": "2026-12-10T14:43:21.366258Z"}
```

### Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/b33f5c02-335f-47ad-bd58-2b312d644a61 \
  -H "X-API-Key: change-me"
```

```json
{
  "payment_id": "b33f5c02-335f-47ad-bd58-2b312d644a61",
  "amount": "150.50",
  "currency": "RUB",
  "description": "Order 1",
  "metadata": {"order_id": 1},
  "status": "succeeded",
  "idempotency_key": "order-1",
  "webhook_url": "http://webhook-receiver:8080/ok",
  "created_at": "2026-12-10T14:43:21.366258Z",
  "processed_at": "2026-12-10T14:43:24.455057Z"
}
```

### Webhook

```json
{"payment_id": "b33f5c02-335f-47ad-bd58-2b312d644a61", "status": "succeeded",
 "amount": "150.50", "currency": "RUB", "processed_at": "2026-12-10T14:43:24.455057Z"}
```

### Dead Letter Queue

Создайте платёж с `"webhook_url": "http://webhook-receiver:8080/fail"` — после трёх неудачных
попыток сообщение окажется в DLQ:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages
# payments.new      0
# payments.new.dlq  1
```

## Тесты

```bash
docker compose -f docker-compose.test.yml run --rm tests pytest -v
docker compose -f docker-compose.test.yml down
```
