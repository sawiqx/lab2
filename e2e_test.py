import requests
import time

GATEWAY_URL = "http://localhost:8082"

print("1. Регистрация пользователя...")
requests.post(f"{GATEWAY_URL}/auth/register", json={"email": "testuser@mail.ru", "password": "pass123", "role": "user"})

print("2. Логин и получение JWT...")
res = requests.post(f"{GATEWAY_URL}/auth/login", json={"email": "testuser@mail.ru", "password": "pass123"})
token = res.json().get("access_token")
headers = {"Authorization": f"Bearer {token}"}
print(f"Токен получен: {token[:20]}...")

print("3. Просмотр товаров...")
res = requests.get(f"{GATEWAY_URL}/catalog/products", headers=headers)
print(f"Статус просмотра: {res.status_code}")

print("4. Создание заказа...")
order_data = {"order_id": "e2e-order-1", "items": [{"name": "Товар", "price": 100, "quantity": 1}]}
res = requests.post(f"{GATEWAY_URL}/orders/orders", json=order_data, headers=headers)
order_id = res.json().get("order_id")
print(f"Заказ создан: {order_id} (Статус: {res.status_code})")

print("5. Ждем обработки оплаты (событие в Kafka)...")
time.sleep(5) # Ждем 5 секунд, пока событие пролетит через Kafka

print("6. Проверка статуса заказа...")
res = requests.get(f"{GATEWAY_URL}/orders/{order_id}", headers=headers)
print(f"Статус заказа: {res.json().get('status')}")

print("7. Проверка аналитики...")
res = requests.get(f"{GATEWAY_URL}/analytics/summary")
print(f"Аналитика: {res.json()}")

print("=== СЦЕНАРИЙ ЗАВЕРШЕН ===")