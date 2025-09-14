# Inkomoko Consumer Service (FastAPI)

This project is a **FastAPI-based consumer service** that reads messages from Kafka topics (`customer_data` and `inventory_data`) and persists them into a PostgreSQL database. It also forwards processed data to an analytics endpoint.

---

## Table of Contents

- [Features](#features)
- [Requirements](#requirements)
- [Setup](#setup)
- [Configuration](#configuration)
- [Database](#database)
- [Running the Application](#running-the-application)
- [Testing](#testing)
- [License](#license)

---

## Features

- Consumes Kafka messages for `customer_data` and `inventory_data`.
- Deduplication of processed messages.
- Persists data to PostgreSQL using SQLAlchemy.
- Sends processed data to an analytics endpoint with retry logic.
- Easy configuration via `.env` using **Python-Decouple**.
- Unit testing with mocked Kafka messages and database.

---

## Requirements

- Python 3.11+
- PostgreSQL 13+
- Kafka (Docker recommended)
- Docker & Docker Compose (for Kafka)
- `pip` (Python package manager)

---

## Setup

1. **Clone the repository**

```bash
git clone https://github.com/yourusername/inkomoko-consumer.git
cd inkomoko-consumer
