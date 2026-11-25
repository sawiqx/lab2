from fastapi import FastAPI, Header, HTTPException, Body
from pydantic import BaseModel
from typing import List, Optional

app = FastAPI(title="Catalog Service")

# Имитация базы данных в памяти
products_db = []

# Модель для товара (используем dict для тела запроса, чтобы точно не было ошибок с названиями полей)
# Если у тебя была своя модель, можешь оставить её, но этот код точно заработает.

@app.get("/products")
def get_products():
    """Просмотр товаров доступен всем авторизованным (шлюз уже проверил токен)"""
    return {"products": products_db}

@app.post("/products")
def create_product(
    product: dict = Body(...), 
    x_user_role: str = Header(None, alias="x-user-role")
):
    """
    Создание товара. Доступно ТОЛЬКО для роли admin.
    Заголовок x-user-role передает API Gateway после проверки JWT.
    """
    # Выводим в консоль для наглядности на защите
    print(f"[CATALOG] Получен запрос на создание товара. Роль от Gateway: {x_user_role}", flush=True)
    
    # ПРОВЕРКА RBAC
    if x_user_role != "admin":
        # Если роль не admin, возвращаем 403
        raise HTTPException(status_code=403, detail="Forbidden: admin only")
    
    # Если роль admin, сохраняем товар (в нашем случае просто добавляем в список)
    products_db.append(product)
    
    return {
        "status": "success", 
        "message": "Товар успешно создан", 
        "product": product
    }

@app.delete("/products/{product_id}")
def delete_product(
    product_id: int, 
    x_user_role: str = Header(None, alias="x-user-role")
):
    """Удаление товара — тоже только для админа"""
    print(f"[CATALOG] Попытка удаления товара ID={product_id}. Роль: {x_user_role}", flush=True)
    
    if x_user_role != "admin":
        raise HTTPException(status_code=403, detail="Forbidden: admin only")
        
    return {"status": "success", "message": f"Товар {product_id} удален"}