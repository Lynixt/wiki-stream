import json
import requests
from kafka import KafkaProducer
import traceback

# Kafka setup
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = 'reddit-comments'

# Wikipedia Recent Changes stream
URL = "https://stream.wikimedia.org/v2/stream/recentchange"

print("Listening to Wikipedia changes...")

try:
  
    headers = {'User-Agent': 'DataEngineeringProject/1.0 (xaverius717@gmail.com)'}
    response = requests.get(URL, stream=True, timeout=30, headers=headers)
    print(f"Response status: {response.status_code}")
    
    for line in response.iter_lines(decode_unicode=True):
        if line and line.startswith('data:'):
            try:
                json_str = line[5:].strip()  # Remove "data:" prefix
                change = json.loads(json_str)
                if change.get('type') == 'edit' and change.get('title'):
                    record = {
                        'title': change.get('title'),
                        'user': change.get('user'),
                        'wiki': change.get('wiki'),
                        'timestamp': change.get('meta', {}).get('dt'),
                        'comment': str(change.get('comment', ''))[:200]
                    }
                    producer.send(TOPIC, record)
                    print(f"Sent: {record['title']} by {record['user']}")
            except Exception as e:
                pass  # Skip malformed lines
                
except Exception as e:
    print(f"Error: {e}")
    traceback.print_exc()