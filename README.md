# Spark Streaming Lab - File & Kafka Streaming

## Project Overview

This project implements two approaches to real-time data streaming using Apache Spark:
- **Part 1**: File-based streaming (monitoring CSV files)
- **Part 2**: Kafka-based streaming (real-time message queue)

## Project Structure

```
big data project/
├── docker-compose.yml          # Kafka & Zookeeper containers
├── requirements.txt            # Python dependencies
├── data/
│   ├── sensor_logs/           # Directory for CSV files (Part 1)
│   └── sensor_data.csv        # Sample sensor data for Kafka
└── src/
    ├── file_streaming.py      # Part 1: File-based streaming
    ├── kafka_producer.py      # Part 2: Kafka producer
    └── kafka_streaming.py     # Part 2: Kafka consumer
```

## Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Java 8+ (for Spark)
- Spark 3.5.0

## Setup Instructions

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Start Kafka & Zookeeper (for Part 2)

```bash
docker-compose up -d
```

Verify Kafka is running:
```bash
docker-compose ps
```

### 3. Create Kafka Topic (Optional - auto-created)

```bash
docker-compose exec kafka kafka-topics --create \
  --topic sensor-topic \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

---

## Part 1: File-Based Streaming

### Objective
Monitor a folder (`data/sensor_logs/`) for new CSV files and compute average temperature.

### How to Run

**Terminal 1**: Start the Spark streaming consumer
```bash
cd /Users/macbookair/Desktop/big\ data\ project
python src/file_streaming.py
```

**Terminal 2**: Add CSV files to trigger processing
```bash
cp data/sensor_data.csv data/sensor_logs/file1.csv
cp data/sensor_data.csv data/sensor_logs/file2.csv
```

### Expected Output
```
Starting File Streaming from: data/sensor_logs
Watching for new CSV files...
Streaming started. Waiting for data...

---BATCH 0---
+------------------+
|avg_temperature   |
+------------------+
|23.06             |
+------------------+
```

### Key Features
- **Micro-batch processing**: Files processed in batches
- **One-time processing**: Each file processed exactly once
- **Low latency**: Good for batch ingestion (5-60 minute intervals)
- **Suitable for**: IoT devices, batch exports, periodic file uploads

---

## Part 2: Kafka-Based Streaming

### Objective
Build a real-time pipeline: CSV Data → Kafka Producer → Spark Consumer → Windowed Average

### Architecture

```
┌─────────────────┐
│  sensor_data.csv │
└────────┬────────┘
         │
    ┌────▼─────────┐
    │   Producer   │
    │  (sends to   │
    │  Kafka)      │
    └────┬─────────┘
         │
    ┌────▼──────────────────┐
    │  Kafka Broker         │
    │  (sensor-topic)       │
    └────┬──────────────────┘
         │
    ┌────▼─────────────────┐
    │  Spark Consumer       │
    │  (windowed avg: 5min) │
    └──────────────────────┘
```

### How to Run

**Prerequisites**: Kafka should be running (from docker-compose)

**Terminal 1**: Start the Spark streaming consumer
```bash
cd /Users/macbookair/Desktop/big\ data\ project
python src/kafka_streaming.py
```

**Terminal 2**: Run the Kafka producer (in a new terminal)
```bash
cd /Users/macbookair/Desktop/big\ data\ project
python src/kafka_producer.py
```

### Expected Output

**Consumer Terminal**:
```
Kafka Streaming Consumer - Sensor Data
============================================================
Connecting to Kafka broker at localhost:9092...
Connected to Kafka!

---BATCH 1---
+-----------------------+---------+---------+
|          window_start |sensor_id|avg_temperature|
+-----------------------+---------+---------+
|2025-12-01 10:00:00   |sensor_001|22.87   |
|2025-12-01 10:01:00   |sensor_002|23.25   |
|2025-12-01 10:03:00   |sensor_003|24.30   |
+-----------------------+---------+---------+
```

### Key Features
- **Near real-time processing**: Low latency (~seconds)
- **Windowed aggregation**: 5-minute windows with 1-minute slides
- **Scalable**: Kafka handles high-frequency data
- **Distributed**: Can handle multiple producers/consumers
- **Suitable for**: Real-time systems, IoT streams, monitoring dashboards

---

## Comparison: File Streaming vs Kafka Streaming

| Aspect | File Streaming | Kafka Streaming |
|--------|---|---|
| **Latency** | High (5min-1hr) | Low (seconds) |
| **Throughput** | Low to Medium | High |
| **Scalability** | Medium | Very High |
| **Complexity** | Simple | Moderate |
| **Use Case** | Batch ingestion | Real-time systems |
| **Infrastructure** | File system only | Kafka cluster |
| **Data Loss** | Possible | Fault-tolerant (replicated) |
| **Example** | Hourly sensor exports | Live IoT sensor streams |

---

## Troubleshooting

### Kafka Connection Issues
```bash
# Check if Kafka is running
docker-compose ps

# View Kafka logs
docker-compose logs kafka

# Restart Kafka
docker-compose restart kafka
```

### Port Already in Use
```bash
# List processes on port 9092
lsof -i :9092

# Kill the process
kill -9 <PID>
```

### Spark Job Hangs
- Ensure Kafka broker is accessible (docker-compose up)
- Check firewall rules
- Try changing `startingOffsets` from "latest" to "earliest"

### No Data Appearing
- Ensure producer sends data before consumer starts listening
- Check Kafka topic has messages: `docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic sensor-topic --from-beginning`

---

## File Descriptions

### docker-compose.yml
- Sets up Zookeeper (coordination) and Kafka (message broker)
- Exposes port 9092 for Spark to connect

### src/file_streaming.py
- Creates Spark session with file-based source
- Reads CSV files from `data/sensor_logs/` directory
- Computes rolling average temperature
- Outputs results to console in complete mode

### src/kafka_producer.py
- Reads `data/sensor_data.csv`
- Sends each row as JSON message to `sensor-topic`
- Simulates real-time stream with 1-second delays

### src/kafka_streaming.py
- Consumes messages from Kafka topic
- Parses JSON into structured format
- Creates 5-minute tumbling windows
- Computes average temperature per window

---

## Deliverables Checklist

- ✅ Working code (docker-compose.yml, Python files)
- ✅ Configuration files (requirements.txt)
- ✅ README with setup instructions
- 📝 Report (5 pages max) - Architecture & Comparison
- 🎬 Demo (10 minutes) - Run both parts live

### Next Steps for Report
1. **Architecture Analysis**
   - Diagram of each approach
   - Component descriptions
   - Data flow explanations

2. **Comparison**
   - Latency, throughput, scalability
   - Pros/cons of each approach
   - When to use each technology

3. **Performance Metrics**
   - Memory usage
   - CPU utilization
   - Processing time

4. **Conclusion**
   - Summary of findings
   - Recommendations

---

## Notes

- Default Kafka bootstrap server: `localhost:9092`
- Default Kafka topic: `sensor-topic`
- File streaming watches: `data/sensor_logs/`
- Windowed aggregation: 5-minute windows, 1-minute slide
- Output mode: "complete" (Part 1), "update" (Part 2)

---

## Demo Tips (10-minute presentation)

1. Start Kafka with docker-compose
2. Run Part 1: Show file-based streaming with CSV files
3. Show latency and output
4. Switch to Part 2: Start consumer → Start producer
5. Show real-time windowed aggregates
6. Discuss differences and use cases
7. Show logs/metrics

**Total Time**: ~10 minutes with explanation
