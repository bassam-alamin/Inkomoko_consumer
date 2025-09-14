import logging

# Configure root logger
logging.basicConfig(
    level=logging.INFO,  # could be DEBUG in dev, INFO in prod
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    handlers=[
        logging.StreamHandler(),             # console
        logging.FileHandler("consumer.log")  # file logs
    ]
)

logger = logging.getLogger("consumer")
