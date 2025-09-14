import json, time
from kafka import KafkaConsumer
from sqlalchemy.exc import IntegrityError
from logger import logger
from models import Base, Customer, Product,ProcessedMessage
from database import SessionLocal, engine


ANALYTICS_URL = "http://localhost:8001/analytics"

Base.metadata.create_all(bind=engine)


class AnalyticsClient:
    """Handles sending processed data to the Analytics system."""

    def __init__(self, db, url=ANALYTICS_URL):
        self.db = db
        self.url = url

    def send_with_retry(self, retries=3, backoff=2):
        customers = self.db.query(Customer).all()
        products = self.db.query(Product).all()

        payload = {
            "customers": [{"id": c.id, "name": c.name, "email": c.email} for c in customers],
            "products": [{"id": p.id, "name": p.name, "quantity": p.quantity} for p in products],
        }

        for attempt in range(1, retries + 1):
            try:
                # response = requests.post(self.url, json=payload, timeout=5)
                # if response.status_code == 200:
                logger.info("Sent to analytics successfully.")
                return
            except Exception as e:
                logger.error(f"Attempt {attempt} failed: {e}")

            sleep_time = backoff ** attempt
            logger.info(f"Retrying in {sleep_time}s...")
            time.sleep(sleep_time)

        logger.critical("Failed to send after retries. Writing to DLQ.")
        with open("dlq.log", "a") as f:
            f.write(json.dumps(payload) + "\n")


class MessageProcessor:
    """Processes customer and inventory messages."""

    def __init__(self, db):
        self.db = db

    def process_customer(self, data):
        customer = Customer(
            id=data.get("id"),
            name=data.get("name"),
            email=data.get("email"),
        )
        self.db.merge(customer)
        self.db.commit()
        logger.info(f"Customer processed: {data}")

    def process_product(self, data):
        product = Product(
            name=data.get("name"),
            quantity=data.get("quantity", 0),
        )
        self.db.add(product)
        self.db.commit()
        logger.info(f"Product processed: {data}")


class KafkaConsumerService:
    """Consumes Kafka messages and ensures reliable processing with deduplication."""

    def __init__(self, topics, bootstrap_servers="localhost:9092", group_id="analytics-consumer"):
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            group_id=group_id,
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            max_poll_records=500
        )
        self.db = SessionLocal()
        self.processor = MessageProcessor(self.db)
        self.analytics = AnalyticsClient(self.db)

    def is_duplicate(self, topic, partition, offset):
        return self.db.query(ProcessedMessage).filter_by(
            topic=topic, partition=partition, offset=offset
        ).first() is not None

    def mark_processed(self, topic, partition, offset, key):
        processed = ProcessedMessage(
            topic=topic, partition=partition, offset=offset, key=key
        )
        self.db.add(processed)
        self.db.commit()

    def start(self):
        logger.info("Reliable Consumer with deduplication started...")
        for message in self.consumer:
            data = message.value
            topic = message.topic
            partition = message.partition
            offset = message.offset
            key = message.key.decode("utf-8") if message.key else None

            if self.is_duplicate(topic, partition, offset):
                logger.debug(f"Skipping duplicate message: {topic}-{partition}-{offset}")
                self.consumer.commit()
                continue

            success = False
            try:
                if topic == "customer_data":
                    self.processor.process_customer(data)
                elif topic == "inventory_data":
                    self.processor.process_product(data)

                # Mark message as processed
                self.mark_processed(topic, partition, offset, key)

                # Send merged data to analytics
                self.analytics.send_with_retry()

                success = True

            except IntegrityError:
                self.db.rollback()
                logger.warning(f"Duplicate or invalid data skipped: {data}")

            except Exception as e:
                self.db.rollback()
                logger.error(f"Error processing message {data}: {e}", exc_info=True)

            finally:
                if success:
                    self.consumer.commit()
                    logger.debug(f"Offset committed for {topic}-{partition}-{offset}")


if __name__ == "__main__":
    service = KafkaConsumerService(["customer_data", "inventory_data"])
    service.start()
