from fastapi import FastAPI, Depends
from sqlalchemy.orm import Session
import threading

from database import SessionLocal
from models import Customer
from consumer import KafkaConsumerService

app = FastAPI()

# Dependency: DB session per request
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# REST endpoint to list customers
@app.get("/customers")
def get_customers(db: Session = Depends(get_db)):
    return db.query(Customer).all()

# Background Kafka consumer thread
@app.on_event("startup")
def start_kafka_consumer():
    def run_consumer():
        service = KafkaConsumerService(["customer_data", "inventory_data"])
        service.start()

    thread = threading.Thread(target=run_consumer, daemon=True)
    thread.start()
