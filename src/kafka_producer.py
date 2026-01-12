from kafka import KafkaProducer
import json
import time
import random
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

topic_name = 'smarttech-sensor-stream'

print(f"Lancement du simulateur SmartTech (Kafka)... Envoi vers {topic_name}")

try:
    while True:
        data = {
            "timestamp": datetime.now().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "device_id": f"sensor-{random.choice(['temp', 'hum', 'co2'])}-{random.randint(1, 50):03d}",
            "building": random.choice(["A", "B", "C"]),
            "floor": random.randint(1, 5),
            "type": random.choice(["temperature", "humidity", "co2"]),
            "value": round(random.uniform(15.0, 35.0) if random.random() > 0.1 else 999.0, 2), # Simule parfois une erreur (999)
            "unit": "metric"
        }
        
        producer.send(topic_name, value=data)
        print(f"[KAFKA] Donnée envoyée : {data['device_id']} ({data['type']}: {data['value']})")
        time.sleep(1)
except KeyboardInterrupt:
    print("Arrêt du producteur.")
    producer.close()