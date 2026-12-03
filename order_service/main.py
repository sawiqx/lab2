import uuid
import logging
import time
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Header, Response
from pydantic import BaseModel
from typing import List

# --- 1. ИМПОРТЫ ЛОГИРОВАНИЯ ---
from pythonjsonlogger import jsonlogger

logger = logging.getLogger("order_service")
logger.setLevel(logging.INFO)
logHandler = logging.StreamHandler()
formatter = jsonlogger.JsonFormatter('%(asctime)s %(levelname)s %(name)s %(message)s')
logHandler.setFormatter(formatter)
logger.addHandler(logHandler)

# --- 2. ИМПОРТЫ МЕТРИК ---
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
REQUEST_COUNT = Counter('http_requests_total', 'Total requests', ['method', 'endpoint', 'status'])
REQUEST_LATENCY = Histogram('http_request_duration_seconds', 'Request latency', ['endpoint'])
ORDERS_CREATED = Counter('orders_created_total', 'Total orders created')

# --- 3. ИМПОРТЫ OPENTELEMETRY ---
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.propagate import set_global_textmap
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

# --- 4. ИМПОРТЫ ИЗ ДРУГИХ ФАЙЛОВ ---
from event_store import event_store
from aggregate import rehydrate
from business_rules import assert_can_pay, assert_can_cancel, BusinessRuleError
from kafka_producer import start_producer, stop_producer, publish_event
from kafka_consumer import start_read_model_consumer
from read_model import read_model

# Импорты из ЛР5
import grpc
import pybreaker
import payment_pb2
import payment_pb2_grpc

# --- 5. НАСТРОЙКА LIFESPAN (KAFKA) ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    await start_producer()
    consumer_task = start_read_model_consumer()
    yield
    consumer_task.cancel()
    await stop_producer()

# --- 6. СОЗДАЕМ ПРИЛОЖЕНИЕ (ВАЖНО: ДО ВСЕХ ДЕКОРАТОРОВ!) ---
app = FastAPI(title="Order Service (CQRS + ES)", lifespan=lifespan)

# --- 7. НАСТРОЙКА OPENTELEMETRY (ТЕПЕРЬ app УЖЕ СУЩЕСТВУЕТ) ---
provider = TracerProvider()
processor = BatchSpanProcessor(OTLPSpanExporter(endpoint="http://jaeger:4318/v1/traces"))
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)
set_global_textmap(TraceContextTextMapPropagator())
FastAPIInstrumentor.instrument_app(app)

# --- 8. ЭНДПОИНТ ДЛЯ МЕТРИК ---
@app.get("/metrics")
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

# --- 9. CIRCUIT BREAKER ---
payment_breaker = pybreaker.CircuitBreaker(fail_max=3, reset_timeout=10)

class PaymentListener(pybreaker.CircuitBreakerListener):
    def state_change(self, cb, old_state, new_state):
        print(f"\n[!!!CIRCUIT BREAKER!!!] Состояние: {old_state.name} -> {new_state.name}\n", flush=True)

payment_breaker.add_listener(PaymentListener())

@payment_breaker
def call_grpc_payment(order_id: str, amount: float, simulate_failure: bool):
    channel = grpc.insecure_channel('payment-service:50051')
    stub = payment_pb2_grpc.PaymentServiceStub(channel)
    request = payment_pb2.PaymentRequest(order_id=order_id, amount=amount, simulate_failure=simulate_failure)
    return stub.CheckPaymentStatus(request, timeout=2)

def payment_fallback(order_id: str, amount: float, simulate_failure: bool, exc):
    return {"status": "PROCESSING", "message": "Платежная система временно недоступна"}

# --- 10. МОДЕЛИ ДАННЫХ ---
class OrderItem(BaseModel):
    name: str
    price: float
    quantity: int = 1

class OrderCreate(BaseModel):
    order_id: str | None = None
    items: List[OrderItem]
    total_amount: float | None = None

# --- 11. ЭНДПОИНТЫ ---
@app.post("/orders", status_code=201)
async def create_order(req: OrderCreate, x_user_role: str = Header(None, alias="x-user-role")):
    # Проверка RBAC (для ЛР7)
    if x_user_role and x_user_role not in ["user", "admin"]:
        raise HTTPException(status_code=403, detail="Forbidden: authorized users only")

    ORDERS_CREATED.inc()
    order_id = req.order_id or str(uuid.uuid4())
    
    if event_store.load(order_id):
        raise HTTPException(409, f"Order {order_id} already exists")

    total = req.total_amount or sum(i.price * i.quantity for i in req.items)
    payload = {"items": [i.model_dump() for i in req.items], "total_amount": total}
    
    event = event_store.append(order_id, "OrderCreated", payload, expected_version=0)
    await publish_event(event.to_dict())
    return {"order_id": order_id, "version": event.version}

@app.post("/orders/{order_id}/pay")
async def pay_order(order_id: str):
    events = event_store.load(order_id)
    if not events:
        raise HTTPException(404, "Order not found")
    state = rehydrate(events)
    try:
        assert_can_pay(state)
    except BusinessRuleError as e:
        raise HTTPException(409, str(e))

    event = event_store.append(order_id, "OrderPaid", {"amount": state.total_amount}, expected_version=state.version)
    await publish_event(event.to_dict())
    return {"order_id": order_id, "status": "PAID", "version": event.version}

@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: str):
    events = event_store.load(order_id)
    if not events:
        raise HTTPException(404, "Order not found")
    state = rehydrate(events)
    try:
        assert_can_cancel(state)
    except BusinessRuleError as e:
        raise HTTPException(409, str(e))

    event = event_store.append(order_id, "OrderCancelled", {"reason": "user requested"}, expected_version=state.version)
    await publish_event(event.to_dict())
    return {"order_id": order_id, "status": "CANCELLED", "version": event.version}

@app.get("/orders/{order_id}")
async def get_order(order_id: str):
    order = read_model.get(order_id)
    if not order:
        raise HTTPException(404, "Not yet projected (eventual consistency)")
    return order

@app.get("/orders")
async def list_orders():
    return read_model.list_all()

@app.get("/orders/{order_id}/events")
async def get_order_events(order_id: str):
    events = event_store.load(order_id)
    if not events:
        raise HTTPException(404, "Order not found")
    state = rehydrate(events)
    return {
        "events": [e.to_dict() for e in events],
        "rehydrated_state": {
            "order_id": state.order_id,
            "status": state.status,
            "total_amount": state.total_amount,
            "version": state.version
        },
    }