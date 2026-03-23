"""
products_service.py — Service Produits avec Kafka
Port: 8001
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaProducer, KafkaConsumer
import json
import threading

app = FastAPI(title="Products Service", version="1.0.0")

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
products_db = {
    1: [
        {"id": 1, "name": "Python Avancé",    "price": 39.99, "category": "Livre"},
        {"id": 2, "name": "Stylo Ergonomique","price":  4.99, "category": "Papeterie"},
    ],
    2: [
        {"id": 3, "name": "Laptop Pro M3",    "price": 1899.00, "category": "Électronique"},
        {"id": 4, "name": "Souris Mécanique", "price":   59.99, "category": "Électronique"},
    ],
    3: [
        {"id": 5, "name": "Carnet Moleskine",  "price": 19.99, "category": "Papeterie"},
        {"id": 6, "name": "Appareil Photo X7", "price": 449.00, "category": "Photo"},
        {"id": 7, "name": "Trépied Carbon",    "price": 129.99, "category": "Photo"},
    ],
}


# ─── Endpoints REST ─────────────────────────────────────────────────────────

@app.get("/")
async def root():
    return {"service": "Products Service", "status": "running", "port": 8001}


@app.get("/products/{user_id}")
async def get_products(user_id: int):
    products = products_db.get(user_id, [])
    return {"user_id": user_id, "products": products}


@app.get("/products")
async def list_all_products():
    all_products = []
    for prods in products_db.values():
        all_products.extend(prods)
    return all_products


# ─── Kafka Consumer (thread) ─────────────────────────────────────────────────

def process_kafka_requests():
    """Écoute les demandes user_requests et publie les réponses product_responses."""
    try:
        consumer = KafkaConsumer(
            'user_requests',
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='latest',
            group_id='products-service-group'
        )
        print("[Kafka] Products Service à l'écoute sur 'user_requests'...")
        for message in consumer:
            user_id = message.value.get('user_id')
            products = products_db.get(user_id, [])
            print(f"[Kafka] Requête reçue pour user_id={user_id} → {len(products)} produit(s)")
            producer.send('product_responses', {
                'user_id': user_id,
                'products': products
            })
            producer.flush()
    except Exception as e:
        print(f"[Kafka Consumer] Erreur: {e}")


# Démarrer le consumer Kafka en arrière-plan
kafka_thread = threading.Thread(target=process_kafka_requests, daemon=True)
kafka_thread.start()
