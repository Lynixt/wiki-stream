import json
import psycopg2
from kafka import KafkaConsumer

# Kafka setup - start from latest messages
consumer = KafkaConsumer(
    'reddit-comments',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='wiki-consumer-group'
)

# PostgreSQL setup
conn = psycopg2.connect(
    host='localhost',
    port=5434,
    database='reddit_stream',
    user='dataengineer',
    password='secretpassword'
)
cursor = conn.cursor()

cursor.execute("""
    CREATE TABLE IF NOT EXISTS wiki_changes (
        id SERIAL PRIMARY KEY,
        title VARCHAR(500),
        username VARCHAR(200),
        wiki VARCHAR(50),
        change_timestamp VARCHAR(50),
        comment VARCHAR(200),
        ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
""")
conn.commit()

print("Waiting for messages...")
for message in consumer:
    data = message.value
    cursor.execute("""
        INSERT INTO wiki_changes (title, username, wiki, change_timestamp, comment)
        VALUES (%s, %s, %s, %s, %s)
    """, (data['title'], data['user'], data['wiki'], data['timestamp'], data['comment']))
    conn.commit()
    print(f"Stored: {data['title']} by {data['user']}")