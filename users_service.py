"""
users_service.py — Service Utilisateurs avec Kafka
Port: 8000
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaProducer, KafkaConsumer
import json
import threading
import time

app = FastAPI(title="Users Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── Configuration Kafka ────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# ─── Base de données fictive ────────────────────────────────────────────────
users_db = {
    1: {"id": 1, "name": "Alice Martin",   "email": "alice@example.com",  "role": "Admin"},
    2: {"id": 2, "name": "Bob Dupont",     "email": "bob@example.com",    "role": "User"},
    3: {"id": 3, "name": "Clara Moreau",   "email": "clara@example.com",  "role": "Editor"},
}

# ─── Cache des réponses Kafka ───────────────────────────────────────────────
product_responses_cache: dict = {}
cache_lock = threading.Lock()


def kafka_listener():
    """Écoute en arrière-plan les réponses produits depuis Kafka."""
    try:
        consumer = KafkaConsumer(
            'product_responses',
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='latest',
            consumer_timeout_ms=1000,
            group_id='users-service-group'
        )
        while True:
            records = consumer.poll(timeout_ms=500)
            for tp, messages in records.items():
                for message in messages:
                    data = message.value
                    uid = data.get('user_id')
                    with cache_lock:
                        product_responses_cache[uid] = data.get('products', [])
    except Exception as e:
        print(f"[Kafka Listener] Erreur: {e}")


# Démarrer le listener Kafka dans un thread dédié
listener_thread = threading.Thread(target=kafka_listener, daemon=True)
listener_thread.start()


# ─── Endpoints ──────────────────────────────────────────────────────────────

@app.get("/")
async def root():
    return {"service": "Users Service", "status": "running", "port": 8000}


@app.get("/users")
async def list_users():
    return list(users_db.values())


@app.get("/users/{user_id}")
async def get_user(user_id: int):
    user = users_db.get(user_id)
    if not user:
        return {"error": f"Utilisateur {user_id} introuvable"}

    # Publier une demande via Kafka
    producer.send('user_requests', {'user_id': user_id})
    producer.flush()
    print(f"[Kafka] Demande publiée pour user_id={user_id}")

    # Attendre la réponse (max 3 secondes)
    timeout = 3.0
    interval = 0.1
    elapsed = 0.0

    with cache_lock:
        product_responses_cache.pop(user_id, None)  # nettoyer cache précédent

    while elapsed < timeout:
        time.sleep(interval)
        elapsed += interval
        with cache_lock:
            if user_id in product_responses_cache:
                products = product_responses_cache.pop(user_id)
                return {**user, "products": products, "source": "kafka"}

    # Timeout: retourner l'utilisateur sans produits
    return {**user, "products": [], "source": "timeout"}
