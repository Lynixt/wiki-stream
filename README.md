# Wiki Stream

Real-time streaming pipeline that captures live Wikipedia edits, processes them through Apache Kafka, and stores them in Databricks cloud data warehouse.

## Architecture

```
[Wikipedia SSE API] → [Kafka Producer] → [Kafka Topic] → [Kafka Consumer] → [Databricks]
    Real-time            Python          wiki-changes       Python           Cloud DW
    firehose                                                                  wiki_changes
```

## How It Works

1. **Producer** connects to Wikipedia's Server-Sent Events (SSE) stream of global edits
2. Each edit is serialized to JSON and sent to a Kafka topic (`wiki-changes`)
3. **Consumer** reads from Kafka and writes to Databricks using the SQL connector
4. Data is queryable instantly in Databricks SQL Warehouse

## Tech Stack

- **Apache Kafka** (Confluent 7.5) - message broker
- **Python** (kafka-python, databricks-sql-connector) - producer and consumer
- **Databricks** (Community Edition) - cloud data warehouse
- **Docker & Docker Compose** - local Kafka and Zookeeper
- **Wikipedia SSE API** - free, no-auth real-time data source

## How to Run

1. Clone the repo

   ```
   git clone https://github.com/Lynixt/wiki-stream.git
   cd wiki-stream
   ```

2. Install dependencies

   ```
   pip install -r requirements.txt
   ```

3. Create a `.env` file:

   ```
   DATABRICKS_HOST=your_host.cloud.databricks.com
   DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your_warehouse_id
   DATABRICKS_TOKEN=your_personal_access_token
   ```

4. Start Kafka

   ```
   docker compose up -d
   ```

5. Create the Kafka topic

   ```
   docker exec -it wiki_kafka kafka-topics --create --topic wiki-changes --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
   ```

6. Run the producer

   ```
   python producer.py
   ```

7. In a second terminal, run the consumer

   ```
   python consumer_databricks.py
   ```

8. Verify in Databricks SQL Editor
   ```sql
   SELECT COUNT(*) FROM wiki_stream.wiki_changes;
   SELECT * FROM wiki_stream.wiki_changes ORDER BY ingested_at DESC LIMIT 10;
   ```

## Sample Output

```
Stored in Databricks: Deaths in 2026 by Folengo
Stored in Databricks: File:Flag of the Scottish Republican Socialist Movement.svg by SchlurcherBot
Stored in Databricks: المنتقمون: يوم القيامة by تامر
```

## What I Learned

- Real-time streaming architecture with Kafka
- Producer/consumer pattern with message queues
- Server-Sent Events (SSE) for live data ingestion
- Databricks cloud data warehouse integration
- SQL Warehouses and connection management
- Secret management and Git security practices

## Portfolio

This is Project 3 of 3 in my data engineering portfolio.

- [Project 1: Broken Miner](https://github.com/Lynixt/Broken-Miner) - Airflow, Docker, PostgreSQL, Telegram alerts
- [Project 2: Superstore Warehouse](https://github.com/Lynixt/superstore-warehouse) - dbt, dimensional modeling, CI/CD
- **Project 3: Wiki Stream** - Kafka, Databricks, real-time streaming

[📁 View Full Portfolio](https://github.com/Lynixt/data-engineering-portfolio)
