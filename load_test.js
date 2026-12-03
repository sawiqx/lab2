import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  stages: [
    { duration: '20s', target: 20 }, 
    { duration: '30s', target: 50 }, 
    { duration: '10s', target: 0 },  
  ],
};

export default function () {
  const loginRes = http.post('http://host.docker.internal:8082/auth/login', JSON.stringify({
    email: 'testuser@mail.ru',
    password: 'pass123'
  }), { headers: { 'Content-Type': 'application/json' } });

  // Проверяем только логин
  check(loginRes, { 'login success': r => r.status === 200 });
  sleep(1);
}