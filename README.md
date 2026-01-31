Real-Time Streaming Pipeline using Kafka, Spark & PostgreSQL
📌 Overview
This project implements a real-time data streaming pipeline using Apache Kafka, Apache Spark Structured Streaming, and PostgreSQL, all orchestrated with Docker Compose.
The pipeline continuously produces events, streams them through Kafka, processes them using Spark, and persists the processed data into PostgreSQL.
🏗️ Architecture


Kafka Producer
      |
      v
Apache Kafka (user_events topic)
      |
      v
Apache Spark Structured Streaming
      |
      v
PostgreSQL Database
🛠️ Tech Stack
Apache Kafka – Distributed event streaming platform
Apache Spark (Structured Streaming) – Real-time stream processing
PostgreSQL – Persistent data storage
Docker & Docker Compose – Containerization & orchestration
Python – Producer & Spark streaming logic
📂 Project Structure

real-time-streaming-pipeline/
│
├── docker-compose.yml
├── Dockerfile
├── spark_streaming.py
│
├── kafka/
│   └── producer.py
│
└── README.md
⚙️ Prerequisites
Docker
Docker Compose
Git
(No local Spark or Kafka installation required)
🚀 Setup & Run Instructions
1️⃣ Clone the Repository

Bash
git clone https://github.com/Vennela-Gogu/real-time-streaming-pipeline.git
cd real-time-streaming-pipeline
2️⃣ Start All Services

Bash
docker-compose up -d --build
This will start:
Zookeeper
Kafka
Spark
PostgreSQL
3️⃣ Create Kafka Topic

Bash
docker exec -it real-time-streaming-pipeline-kafka-1 kafka-topics \
--create \
--topic user_events \
--bootstrap-server kafka:9092 \
--partitions 1 \
--replication-factor 1
4️⃣ Run Kafka Producer

Bash
python kafka/producer.py
This continuously sends events to the Kafka topic.
5️⃣ Spark Streaming Job
The Spark container automatically runs:

Bash
spark-submit spark_streaming.py
Spark:
Reads messages from Kafka
Parses and processes the data
Writes results into PostgreSQL
🗄️ PostgreSQL Details
Database: streaming_db
Table: user_events
Port: 5432
You can connect using:

Bash
psql -h localhost -p 5432 -U postgres
✅ Features Implemented
Continuous Kafka message production
Kafka topic-based streaming
Spark Structured Streaming integration
Real-time data processing
Persistent storage using PostgreSQL
Fully Dockerized setup
Fault-tolerant and scalable design