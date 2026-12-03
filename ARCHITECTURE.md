# Архитектура системы

## Схема
(Вставь сюда картинку схемы Observability из 8-й лабы)

## Описание сервисов
| Сервис | Зона ответственности | Порт | Технологии |
|---|---|---|---|
| API Gateway | Маршрутизация, JWT, Rate Limit | 8082 | FastAPI, SlowAPI |
| Auth | Аутентификация, выдача токенов | 8000 (внутр.) | FastAPI, PyJWT |
| Catalog | Управление товарами | 8000 (внутр.) | FastAPI |
| Order | Заказы, Saga, Event Sourcing | 8000 (внутр.) | FastAPI, Kafka |
| Payment | Оплата (gRPC) | 50051 | gRPC, Python |
| Analytics | Сбор статистики (CQRS) | 8005 | FastAPI, Kafka |
| Notification | Уведомления | 8000 (внутр.) | FastAPI, RabbitMQ |