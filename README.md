# Clickstream Analytics Pipeline

> **A production-ready, real-time clickstream analytics pipeline built with AWS, Kafka, PySpark, and Airflow**

## 🏗️ Architecture Overview

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   User Actions  │────▶│  Event Generator │────▶│   Kafka/Kinesis │
│                 │     │    (Faker)       │     │    Streaming    │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                                                           │
┌─────────────────┐     ┌──────────────────┐              │
│   QuickSight    │◀────│      S3          │◀─────────────┘
│   Dashboard     │     │   Raw Storage    │
└─────────────────┘     └──────────────────┘
                                │
                                │
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│   Monitoring    │◀────│    Airflow       │◀────│ PySpark Stream │
│   & Alerts      │     │  Orchestration   │     │   Processor     │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                                │
                                │
                       ┌──────────────────┐     ┌─────────────────┐
                       │    Redshift      │◀────│  Aggregations   │
                       │  Data Warehouse  │     │ & Real-time     │
                       └──────────────────┘     │   Analytics     │
                                                └─────────────────┘
```

## 📋 Table of Contents

- [Features](#-features)
- [Quick Start](#-quick-start)
- [Architecture](#-architecture)
- [Setup Instructions](#-setup-instructions)
- [Usage Examples](#-usage-examples)
- [Configuration](#-configuration)
- [Monitoring](#-monitoring)
- [Troubleshooting](#-troubleshooting)
- [Contributing](#-contributing)

## ✨ Features

### 🔄 Real-time Data Processing
- **Event Simulation**: Realistic clickstream events using Faker library
- **Stream Processing**: Kafka/Kinesis integration for high-throughput event streaming
- **PySpark Streaming**: Real-time aggregations and transformations
- **Multiple Output Formats**: S3 storage and Redshift data warehouse

### 📊 Analytics & Monitoring
- **Real-time Aggregations**: Page clicks, active users, device analytics
- **Time-based Windows**: 1-minute, 5-minute, and 10-minute aggregations
- **Dashboard Ready**: Pre-aggregated data for QuickSight/Tableau
- **Comprehensive Logging**: Structured logging with rotation

### 🛠️ DevOps & Orchestration
- **Airflow Integration**: Complete DAG with health checks and monitoring
- **Docker Support**: Multi-service containerization with docker-compose
- **Automated Deployment**: Unix and Windows deployment scripts
- **Health Monitoring**: System health checks and alerting

## 🚀 Quick Start

### Prerequisites
- Python 3.8+
- Docker & Docker Compose
- Java 11+ (for PySpark)
- AWS Account (for production)

### 1. Clone and Setup
```bash
git clone <repository-url>
cd Clickstream_Analytics_Pipeline

# Unix/Linux/macOS
chmod +x scripts/deploy.sh
./scripts/deploy.sh

# Windows
.\scripts\deploy.ps1
```

### 2. Generate Sample Data
```bash
# Activate virtual environment
source venv/bin/activate  # Unix/Linux/macOS
# or
venv\Scripts\activate     # Windows

# Generate events for 10 minutes at 50 events/second
python click_event_generator.py --duration 10 --rate 50
```

### 3. Process Events
```bash
# Run PySpark streaming processor
python pyspark_stream_processor.py --config config/aws_config.yml
```

### 4. Monitor Pipeline
- **Airflow UI**: http://localhost:8080 (admin/admin)
- **Kafka**: localhost:9092
- **Jupyter**: http://localhost:8888

## 🏛️ Architecture

### Data Flow
1. **Event Generation**: `click_event_generator.py` creates realistic user events
2. **Event Streaming**: Events flow to Kafka/Kinesis topics
3. **Real-time Processing**: PySpark consumes and aggregates events
4. **Data Storage**: Raw data to S3, aggregated data to Redshift
5. **Orchestration**: Airflow coordinates the entire pipeline
6. **Visualization**: QuickSight/Tableau consume Redshift data

### Components

| Component | Description | Technology |
|-----------|-------------|------------|
| Event Generator | Simulates user clickstream events | Python + Faker |
| Message Queue | Event streaming and buffering | Kafka/Kinesis |
| Stream Processor | Real-time data processing | PySpark |
| Data Storage | Raw and processed data | S3 + Redshift |
| Orchestration | Workflow management | Airflow |
| Monitoring | System health and metrics | CloudWatch + Custom |

## 🔧 Setup Instructions

### Local Development

#### 1. Environment Setup
```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # or venv\Scripts\activate on Windows

# Install dependencies
pip install -r requirements.txt
```

#### 2. Configuration
```bash
# Copy environment template
cp config/env_example.txt .env

# Edit .env with your credentials
nano .env  # or code .env
```

#### 3. Start Services
```bash
# Start all services with Docker Compose
docker-compose up -d

# Check service status
docker-compose ps
```

### Production Deployment

#### AWS Setup

1. **S3 Bucket**:
```bash
aws s3 mb s3://your-clickstream-bucket
aws s3api put-bucket-versioning --bucket your-clickstream-bucket --versioning-configuration Status=Enabled
```

2. **Redshift Cluster**:
```sql
-- Run schema creation
psql -h your-cluster.redshift.amazonaws.com -U admin -d dev -f schemas/redshift_tables.sql
```

3. **Airflow on ECS**:
```yaml
# Use the provided docker-compose.yml with EFS for persistence
```

### Kafka Setup

#### Local Kafka
```bash
# Start Kafka with Docker Compose
docker-compose up -d zookeeper kafka

# Create topics
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic clickstream-events --partitions 3 --replication-factor 1
```

#### Amazon MSK
```bash
# Update kafka_config.yml with MSK endpoints
bootstrap_servers: "your-cluster.c2.kafka.us-east-1.amazonaws.com:9092"
```

## 📖 Usage Examples

### Event Generation Examples

#### Basic Usage
```bash
# Generate events for 1 hour at 100 events/second
python click_event_generator.py --duration 60 --rate 100

# Generate with custom config
python click_event_generator.py --config config/custom_config.yml --duration 30
```

#### Event Types Generated
- `page_view`: User views a page
- `click`: User clicks on an element
- `add_to_cart`: Product added to cart
- `purchase`: Transaction completed
- `search`: Search performed
- `login`: User authentication

### Streaming Processing Examples

#### Real-time Aggregations
```python
# Example aggregations performed:
# 1. Page clicks per minute
# 2. Active users per 10-minute window  
# 3. Device and location analytics
```

#### Processing with PySpark
```bash
# Local processing
python pyspark_stream_processor.py --debug

# EMR cluster (production)
spark-submit --deploy-mode cluster \
  --class org.apache.spark.deploy.PythonRunner \
  pyspark_stream_processor.py
```

### Airflow DAG Examples

#### Manual Trigger
```bash
# Trigger DAG manually
airflow dags trigger clickstream_analytics_pipeline
```

#### DAG Monitoring
```python
# Check DAG status
airflow dags state clickstream_analytics_pipeline 2024-01-15
```

## ⚙️ Configuration

### Environment Variables

Create a `.env` file based on `config/env_example.txt`:

```bash
# AWS Configuration
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_DEFAULT_REGION=us-east-1

# Redshift Configuration  
REDSHIFT_HOST=your-cluster.redshift.amazonaws.com
REDSHIFT_USER=admin
REDSHIFT_PASSWORD=your_password

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

### Configuration Files

#### `config/aws_config.yml`
```yaml
aws:
  region: "us-east-1"
  
s3:
  bucket: "your-clickstream-bucket"
  raw_prefix: "raw-events"
  
redshift:
  cluster_identifier: "clickstream-cluster"
  database: "analytics"
  host: "${REDSHIFT_HOST}"
```

#### `config/kafka_config.yml`
```yaml
stream_type: "kafka"
kafka:
  bootstrap_servers: "localhost:9092"
  topic: "clickstream-events"
  
event_generation:
  events_per_second: 50
  duration_minutes: 60
```

## 📊 Monitoring

### Health Checks

The pipeline includes comprehensive health monitoring:

```python
# System health checks
- Kafka connectivity
- AWS service availability  
- Memory and CPU usage
- Processing lag thresholds
```

### Dashboards

#### QuickSight Setup
```sql
-- Connect to Redshift cluster
-- Import the following queries as data sources

-- Top Pages Query
SELECT 
    page_url,
    clicks_count,
    unique_users,
    avg(duration_seconds) as avg_duration
FROM clickstream_aggregates 
WHERE window_start >= current_date - interval '7 days'
GROUP BY page_url, clicks_count, unique_users
ORDER BY clicks_count DESC;
```

#### Custom Metrics
```python
# Real-time metrics available in dashboard_metrics table:
- total_active_users
- total_page_views  
- conversion_rate
- processing_lag_seconds
```

### Alerting

Configure alerts for:
- Processing lag > 5 minutes
- Error rate > 5%
- Low event throughput (< 100 events/minute)

## 🐛 Troubleshooting

### Common Issues

#### 1. Kafka Connection Issues
```bash
# Check Kafka is running
docker-compose ps kafka

# Test connection
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

#### 2. PySpark Memory Issues
```bash
# Increase driver memory
export SPARK_DRIVER_MEMORY=4g
python pyspark_stream_processor.py
```

#### 3. AWS Permission Issues
```bash
# Test AWS connectivity
aws s3 ls s3://your-bucket
aws redshift describe-clusters
```

### Logs Location

- **Application Logs**: `logs/`
- **Airflow Logs**: `logs/airflow/`
- **Docker Logs**: `docker-compose logs [service-name]`

### Debug Mode

Enable debug logging:
```bash
export PYTHONPATH=$PWD
python click_event_generator.py --log-level DEBUG
```

## 🧪 Testing

Run the test suite:
```bash
python examples/test_pipeline.py
```

The test suite validates:
- Event generation functionality
- Configuration loading
- Dependencies availability
- Directory structure

## 📈 Performance Tuning

### Kafka Optimization
```yaml
# kafka_config.yml
producer:
  batch_size: 32768
  linger_ms: 10
  compression_type: "snappy"
```

### Spark Optimization
```python
# Spark configuration
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.streaming.stateStore.maintenanceInterval", "60s")
```

### Redshift Optimization
- Use appropriate SORT and DIST keys
- Implement data partitioning
- Monitor query performance

## 🔒 Security

### IAM Policies

Create IAM role with minimal required permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::clickstream-bucket/*"
    }
  ]
}
```

### Network Security
- Use VPC endpoints for S3/Redshift
- Implement security groups
- Enable encryption in transit and at rest

## 📚 Additional Resources

- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Airflow Documentation](https://airflow.apache.org/docs/)
- [AWS Redshift Best Practices](https://docs.aws.amazon.com/redshift/latest/dg/c_best-practices.html)
- [Kafka Producer Documentation](https://kafka.apache.org/documentation/#producerapi)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🎯 Roadmap

- [ ] Real-time ML feature engineering
- [ ] GraphQL API for data access
- [ ] Enhanced monitoring with Grafana
- [ ] Multi-cloud deployment support
- [ ] Automated A/B testing framework

---

**Built with ❤️ by the Data Engineering Team**
