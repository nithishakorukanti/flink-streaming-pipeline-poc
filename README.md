# Flink Streaming Pipeline POC

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![Apache Flink](https://img.shields.io/badge/Apache%20Flink-Patterns-E6526F?logo=apacheflink&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-MSK-231F20?logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-Atlas-47A248?logo=mongodb&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-Passing-brightgreen)

A real-time user interaction event processing pipeline that demonstrates Apache Flink stream processing patterns in Python. Built to showcase stateful processing, event-time semantics, fault tolerance, and production-grade observability for near real-time analytics.

## Architecture

```
                                    Flink Streaming Pipeline
                                    =======================

  +-------------------+      +--------------------------------------------+      +------------------+
  |                   |      |                                            |      |                  |
  |   Kafka Source    |----->|   Event Processor                          |----->|   Kafka Sink     |
  |   (MSK / SASL)   |      |                                            |      |   (Aggregations) |
  |                   |      |   +------------------+  +--------------+   |      |                  |
  +-------------------+      |   | Watermark        |  | State        |   |      +------------------+
                              |   | Generator        |  | Manager      |   |
  User Events:                |   | (bounded out-of- |  | (keyed state |   |      +------------------+
  - clicks                    |   |  orderness)      |  |  checkpoints |   |      |                  |
  - views                     |   +------------------+  |  TTL mgmt)   |   |----->|   MongoDB Atlas   |
  - purchases                 |                         +--------------+   |      |   (Serving Layer) |
                              |   +------------------+                     |      |                  |
                              |   | Windows           |                    |      +------------------+
                              |   | - Tumbling (60s)   |                   |
                              |   | - Sliding (60s/15s)|                   |
                              |   | - Late data side   |                   |
                              |   |   output           |                   |
                              |   +------------------+                     |
                              |                                            |
                              |   +------------------+                     |
                              |   | Observability     |                    |
                              |   | - Metrics (p50/   |                    |
                              |   |   p95/p99)        |                    |
                              |   | - Alerts          |                    |
                              |   | - Structured logs |                    |
                              |   +------------------+                     |
                              +--------------------------------------------+
```

## Key Features Demonstrated

| Feature | Implementation | Flink Concept |
|---------|---------------|---------------|
| **Tumbling Windows** | Fixed 60-second non-overlapping aggregation windows | `TumblingEventTimeWindows.of(Time.seconds(60))` |
| **Sliding Windows** | 60-second windows sliding every 15 seconds | `SlidingEventTimeWindows.of(Time.seconds(60), Time.seconds(15))` |
| **Watermarks** | Bounded-out-of-orderness strategy (5s tolerance) | `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))` |
| **Late Event Handling** | Side output routing for events beyond allowed lateness | `.sideOutputLateData(lateTag)` |
| **Keyed State** | Per-user session state with TTL management | `ValueState<T>` with `StateTtlConfig` |
| **Checkpointing** | Full state snapshots with deterministic restore | `CheckpointConfig` with exactly-once semantics |
| **Fault Tolerance** | Checkpoint-based recovery with state restoration | Aligned checkpoint barriers |
| **Kafka Integration** | MSK-compatible source/sink with SASL_SSL, idempotent writes | `KafkaSource` / `KafkaSink` builders |
| **MongoDB Sink** | Batched upserts with retry logic for real-time serving | Custom `SinkFunction` with buffered writes |
| **Observability** | Latency percentiles, late-event ratio, backpressure alerts | Flink Metrics + Prometheus reporter |

## Tech Stack

- **Language:** Python 3.10+
- **Stream Processing:** Apache Flink patterns (simulated PyFlink semantics)
- **Message Broker:** Apache Kafka (AWS MSK compatible)
- **Database:** MongoDB Atlas (online serving layer)
- **Config:** YAML-based pipeline configuration
- **Testing:** pytest with comprehensive coverage
- **Observability:** Structured JSON logging, metric percentiles, configurable alerts

## Project Structure

```
flink-streaming-pipeline-poc/
├── README.md                        # This file
├── requirements.txt                 # Python dependencies
├── .gitignore                       # Git ignore rules
├── src/
│   ├── __init__.py
│   ├── event_processor.py           # Core windowing and event routing
│   ├── kafka_connector.py           # Kafka source/sink configuration
│   ├── state_manager.py             # Stateful processing with checkpointing
│   ├── watermark_handler.py         # Event-time watermark generation
│   ├── mongo_sink.py                # MongoDB batch writes with retries
│   └── observability.py             # Metrics, logging, alerting
├── tests/
│   ├── __init__.py
│   ├── test_event_processor.py      # Window and late event tests
│   ├── test_state_manager.py        # State, checkpoint, TTL tests
│   ├── test_watermark_handler.py    # Watermark progression tests
│   ├── test_kafka_connector.py      # Config and serialization tests
│   └── test_mongo_sink.py           # Batch write and retry tests
└── config/
    └── pipeline_config.yaml         # Pipeline configuration
```

## Setup

### Prerequisites
- Python 3.10 or higher
- pip

### Installation

```bash
# Clone the repository
git clone https://github.com/nithishakorukanti/flink-streaming-pipeline-poc.git
cd flink-streaming-pipeline-poc

# Create a virtual environment (optional)
python -m venv venv
source venv/bin/activate  # Linux/Mac
venv\Scripts\activate     # Windows

# Install dependencies
pip install -r requirements.txt
```

## Running Tests

```bash
# Run all tests with verbose output
python -m pytest tests/ -v

# Run with coverage report
python -m pytest tests/ -v --cov=src --cov-report=term-missing

# Run a specific test module
python -m pytest tests/test_event_processor.py -v
```

## Configuration

The pipeline is configured via `config/pipeline_config.yaml`. Key settings:

| Setting | Default | Description |
|---------|---------|-------------|
| `pipeline.parallelism` | 4 | Number of parallel task slots |
| `pipeline.checkpoint_interval_ms` | 60000 | Checkpoint interval (1 minute) |
| `pipeline.watermark_max_out_of_orderness_ms` | 5000 | Watermark tolerance (5 seconds) |
| `kafka.security_protocol` | SASL_SSL | MSK authentication protocol |
| `mongodb.batch_size` | 100 | MongoDB write batch size |
| `observability.alert_thresholds.late_event_ratio` | 0.05 | Alert when >5% events are late |
| `observability.alert_thresholds.backpressure_ratio` | 0.3 | Alert when backpressure exceeds 30% |

## Usage Example

```python
from datetime import datetime, timedelta
from src.event_processor import EventProcessor, UserEvent
from src.watermark_handler import WatermarkGenerator
from src.state_manager import StateManager
from src.observability import MetricsCollector

# Initialise components
processor = EventProcessor(tumbling_window_size_ms=60000)
watermarks = WatermarkGenerator(max_out_of_orderness_ms=5000)
state = StateManager(default_ttl_seconds=3600)
metrics = MetricsCollector()

# Process an event
event = UserEvent(
    user_id="user_42",
    event_type="purchase",
    timestamp=datetime.utcnow(),
    properties={"item_id": "SKU-001", "amount": 29.99},
)

# Generate watermark and process
wm = watermarks.generate_watermark(event.timestamp)
result = processor.process_event(event, current_watermark=wm)

# Update keyed state
state.update_state(event.user_id, {"total_purchases": 1})

# Record metrics
metrics.record_event_processed(latency_ms=12.5)

# Check for alerts
alerts = metrics.check_alerts()

# Periodic checkpoint
checkpoint = state.create_checkpoint(metadata={"watermark": wm.isoformat()})
```

## Author

**Nithisha Korukanti**
- GitHub: [nithishakorukanti](https://github.com/nithishakorukanti)
- LinkedIn: [nithishakorukanti](https://linkedin.com/in/nithishakorukanti)
