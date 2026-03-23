"""
gateway_service.py — API Gateway
Port: 8002
"""

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
import httpx

app = FastAPI(title="API Gateway", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

USERS_SERVICE_URL    = "http://localhost:8000"
PRODUCTS_SERVICE_URL = "http://localhost:8001"


# ─── Routes API ──────────────────────────────────────────────────────────────

@app.get("/api/health")
async def health():
    """Vérifier la santé de tous les services."""
    results = {}
    async with httpx.AsyncClient(timeout=2.0) as client:
        for name, url in [("users", USERS_SERVICE_URL), ("products", PRODUCTS_SERVICE_URL)]:
            try:
                r = await client.get(f"{url}/")
                results[name] = {"status": "up", "detail": r.json()}
            except Exception as e:
                results[name] = {"status": "down", "error": str(e)}
    return results


@app.get("/api/users")
async def list_users():
    async with httpx.AsyncClient(timeout=5.0) as client:
        try:
            r = await client.get(f"{USERS_SERVICE_URL}/users")
            return r.json()
        except httpx.ConnectError:
            return {"error": "Users Service indisponible"}


@app.get("/api/users/{user_id}")
async def get_user(user_id: int):
    """
    Appelle le Users Service via HTTP.
    Le Users Service communique en interne avec le Products Service via Kafka.
    """
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            r = await client.get(f"{USERS_SERVICE_URL}/users/{user_id}")
            return r.json()
        except httpx.ConnectError:
            return {"error": "Users Service indisponible"}


@app.get("/api/products/{user_id}")
async def get_products(user_id: int):
    async with httpx.AsyncClient(timeout=5.0) as client:
        try:
            r = await client.get(f"{PRODUCTS_SERVICE_URL}/products/{user_id}")
            return r.json()
        except httpx.ConnectError:
            return {"error": "Products Service indisponible"}


# ─── Frontend statique ───────────────────────────────────────────────────────
app.mount("/", StaticFiles(directory="static", html=True), name="static")
