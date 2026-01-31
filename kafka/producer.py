import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

users = ["u1", "u2", "u3", "u4"]
events = ["click", "view", "purchase"]

while True:
    event = {
        "user_id": random.choice(users),
        "event_type": random.choice(events),
        "event_time": datetime.utcnow().isoformat()
    }
    producer.send("user_events", event)
    print("Sent:", event)
    time.sleep(2)