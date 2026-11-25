from fastapi import FastAPI, HTTPException, Depends
from pydantic import BaseModel
from passlib.context import CryptContext
import jwt
import datetime
import uuid

app = FastAPI(title="Auth Service")
SECRET_KEY = "super_secret_key_for_lab7" # В реальности — только из .env!

# Настройка хеширования паролей
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# Имитация БД (in-memory)
users_db = {}

class UserRegister(BaseModel):
    email: str
    password: str
    role: str = "user"

class UserLogin(BaseModel):
    email: str
    password: str

@app.post("/auth/register")
def register(user: UserRegister):
    if user.email in users_db:
        raise HTTPException(status_code=400, detail="User already exists")
    
    # ХЕШИРУЕМ ПАРОЛЬ (Требование методички!)
    hashed_pw = pwd_context.hash(user.password)
    
    users_db[user.email] = {
        "id": str(uuid.uuid4()),
        "email": user.email,
        "password": hashed_pw,
        "role": user.role
    }
    return {"message": "User registered successfully"}

@app.post("/auth/login")
def login(user: UserLogin):
    db_user = users_db.get(user.email)
    # Проверяем пароль
    if not db_user or not pwd_context.verify(user.password, db_user["password"]):
        raise HTTPException(status_code=401, detail="Invalid credentials")
    
    # Генерация JWT (claims: sub, role, exp)
    payload = {
        "sub": db_user["id"],
        "role": db_user["role"],
        "exp": datetime.datetime.utcnow() + datetime.timedelta(hours=1) # Живет 1 час
    }
    token = jwt.encode(payload, SECRET_KEY, algorithm="HS256")
    
    return {"access_token": token, "token_type": "bearer"}