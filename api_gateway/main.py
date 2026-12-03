from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse
import jwt
import httpx
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

SECRET_KEY = "super_secret_key_for_lab7"
app = FastAPI(title="API Gateway")

# --- НАСТРОЙКА RATE LIMIT ---
limiter = Limiter(key_func=get_remote_address)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# --- АДРЕСА ВНУТРЕННИХ СЕРВИСОВ (Docker DNS) ---
AUTH_SERVICE = "http://auth:8000"
CATALOG_SERVICE = "http://catalog-1:8000"
ORDER_SERVICE = "http://order-service:8000"

# --- MIDDLEWARE ВАЛИДАЦИИ JWT ---
@app.middleware("http")
async def jwt_validation_middleware(request: Request, call_next):
    # Пропускаем логин и регистрацию без проверки токена
    if request.url.path.startswith("/auth/") or request.url.path in ["/docs", "/openapi.json"]:
        return await call_next(request)

    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return JSONResponse(status_code=401, content={"detail": "Missing or invalid token"})

    token = auth_header.split(" ")[1]
    try:
        # Проверка подписи и срока действия
        payload = jwt.decode(token, SECRET_KEY, algorithms=["HS256"])
        
        # Добавляем заголовки для внутренних сервисов
        request.scope["headers"].append((b"x-user-id", payload["sub"].encode()))
        request.scope["headers"].append((b"x-user-role", payload["role"].encode()))
        
    except jwt.ExpiredSignatureError:
        return JSONResponse(status_code=401, content={"detail": "Token expired"})
    except jwt.InvalidTokenError:
        return JSONResponse(status_code=401, content={"detail": "Invalid token"})

    # Передаем запрос дальше во внутренний сервис
    return await call_next(request)

# --- ПРОКСИРОВАНИЕ ЗАПРОСОВ ---
# Этот эндпоинт ловит всё, что летит в Catalog
@app.api_route("/catalog/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
@limiter.limit("100/15minutes")
async def proxy_catalog(request: Request, path: str, body: dict = None):
    return await forward_request(request, CATALOG_SERVICE, path)

@app.api_route("/orders/{path:path}", methods=["GET", "POST"])
@limiter.limit("100/15minutes")
async def proxy_orders(request: Request, path: str, body: dict = None):
    return await forward_request(request, ORDER_SERVICE, path)

@app.post("/auth/login")
#@limiter.limit("5/15minutes")
async def proxy_login(request: Request, body: dict):
    return await forward_request(request, AUTH_SERVICE, "auth/login")

@app.post("/auth/register")
async def proxy_register(request: Request, body: dict):
    return await forward_request(request, AUTH_SERVICE, "auth/register")


# Вспомогательная функция для пересылки
async def forward_request(request: Request, target_url: str, path: str):
    async with httpx.AsyncClient() as client:
        url = f"{target_url}/{path}"
        body = await request.body()
        # Пересылаем оригинальные заголовки (включая x-user-role, добавленные middleware)
        headers = dict(request.headers)
        
        resp = await client.request(
            method=request.method,
            url=url,
            headers=headers,
            content=body,
            params=request.query_params
        )
        return JSONResponse(status_code=resp.status_code, content=resp.json())