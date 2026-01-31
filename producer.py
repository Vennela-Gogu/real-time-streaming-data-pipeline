import json
import time
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

EVENTS = ["page_view", "session_start", "session_end"]
PAGES = ["/home", "/products", "/cart", "/checkout"]
USERS = ["user_A", "user_B", "user_C"]

while True:
    event_time = datetime.utcnow()

    # simulate late data
    if random.random() < 0.2:
        event_time -= timedelta(minutes=3)

    event = {
        "event_time": event_time.isoformat(),
        "user_id": random.choice(USERS),
        "event_type": random.choice(EVENTS),
        "page_url": random.choice(PAGES)
    }

    producer.send("user_activity", event)
    print("Produced:", event)
    time.sleep(1)