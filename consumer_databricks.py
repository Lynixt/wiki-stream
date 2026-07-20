import json
import os
from dotenv import load_dotenv
from kafka import KafkaConsumer
from databricks import sql

load_dotenv()

# Kafka setup
consumer = KafkaConsumer(
    'reddit-comments',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='databricks-consumer-group'
)

# Databricks connection
conn = sql.connect(
    server_hostname=os.getenv("DATABRICKS_HOST"),
    http_path=os.getenv("DATABRICKS_HTTP_PATH"),
    access_token=os.getenv("DATABRICKS_TOKEN")
)
cursor = conn.cursor()

print("Connected to Databricks. Waiting for messages...")
for message in consumer:
    data = message.value
    cursor.execute("""
        INSERT INTO wiki_stream.wiki_changes
        (title, username, wiki, change_timestamp, comment, ingested_at)
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP())
    """, (data['title'], data['user'], data['wiki'], data['timestamp'], data['comment']))
    print(f"Stored in Databricks: {data['title']} by {data['user']}")