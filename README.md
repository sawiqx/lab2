# Проект: Микросервисная архитектура (Лабораторные работы 1-9)

## Как запустить
1. Установите Docker Desktop.
2. Выполните в терминале: `docker compose up -d --build`
3. Дождитесь запуска всех контейнеров (`docker compose ps`).

## Проверка работоспособности
Запустите скрипт E2E: `python e2e_test.py`

## Адреса сервисов
- API Gateway (Swagger): http://localhost:8082/docs
- Grafana: http://localhost:3000 (admin/admin)
- Jaeger: http://localhost:16686
- Prometheus: http://localhost:9090
- Kafka UI: http://localhost:8081