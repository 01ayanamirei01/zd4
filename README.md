# RabbitMQ Microservices Demo

Структура:
- `post_service` — принимает `POST /posts`, не проверяет пользователя напрямую, а отправляет событие в RabbitMQ
- `user_service` — валидирует `user_id` и публикует `post_created` или `post_rejected`
- `notification_service` — слушает `post_created` и логирует уведомление

## Запуск
```bash
docker-compose up --build
```

## Проверка
Успешное создание поста:
```bash
curl -X POST http://localhost:5001/posts \
  -H "Content-Type: application/json" \
  -d '{"user_id": 1, "title": "My first post", "content": "Hello RabbitMQ"}'
```

Ошибка валидации:
```bash
curl -X POST http://localhost:5001/posts \
  -H "Content-Type: application/json" \
  -d '{"user_id": 999, "title": "Bad post", "content": "Unknown user"}'
```

RabbitMQ UI:
- http://localhost:15672
- login: `guest`
- password: `guest`
