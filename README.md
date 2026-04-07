# Fraud Detection Inference System

A real-time fraud detection inference pipeline built with Apache Kafka, XGBoost, and MLflow. This system processes transaction streams, detects fraudulent activities using machine learning, and sends real-time alerts to users via email.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Project Structure](#project-structure)
- [Technology Stack](#technology-stack)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Components](#components)
- [Data Flow](#data-flow)
- [Model Details](#model-details)
- [Alert System](#alert-system)
- [License](#license)

## 🎯 Overview

This repository implements a production-ready fraud detection inference system that:
- Streams transaction data in real-time using Apache Kafka
- Performs fraud detection using a trained XGBoost model
- Sends immediate alerts for suspicious transactions via email
- Supports both batch and real-time processing modes
- Integrates with MLflow for model versioning and management
- Uses DagHub for data version control

## 🏗️ Architecture

The system follows a microservices architecture with three main components:

```
                              ┌───────────────────────────┐
                              │     Transaction Source    │
                              │      │
                              └─────────────┬─────────────┘
                                            │
                                            ▼
                              ┌───────────────────────────┐
                              │   Transaction Producer    │
                              │      (Kafka Producer)     │
                              │  Publishes transactions   │
                              └─────────────┬─────────────┘
                                            │
                                            ▼
                                ┌───────────────────┐
                                │    Kafka Broker   │
                                └─────────┬─────────┘
                                          │
                   ┌──────────────────────┴──────────────────────┐
                   │                                             │
                   ▼                                             ▼
        ┌────────────────────────┐                  ┌────────────────────────┐
        │   Topic: transaction   │                  │   Topic: alertsystem   │
        └─────────────┬──────────┘                  └─────────────┬──────────┘
                      │                                           ▲
                      │                                           │
                      ▼                                           │
         ┌───────────────────────────────-┐                       │
         │   Fraud Detection Consumer     │                       │
         │                                │                       │
         │  • Reads every 1 second        │                       │
         │  • Processes transaction batch │                       │
         │  • Runs fraud detection model  │                       │
         └───────────────┬────────────────┘                       │
                         │                                        │
                         │ Fraud Confidence > 0.4                 │
                         ▼                                        │
              ┌─────────────────────────────┐                     │
              │        Alert Producer       │─────────────────────┘
              │       (Kafka Producer)      │
              │   Sends suspicious alerts   │
              └───────────────┬─────────────┘
                              │
                              ▼
              ┌─────────────────────────────┐
              │      Alert System Consumer  │
              │                             │
              │  • Reads alert messages     │
              │  • Sends notification email │
              └───────────────┬─────────────┘
                              │
                              ▼
                   ┌───────────────────────┐
                   │      Email Service    │
                   │      (SMTP )     │
                   │  Fraud Alert to User  │
                   └───────────────────────┘

```

## ✨ Features

### Core Functionality
- **Real-time Transaction Processing**: Processes transaction streams with configurable burst patterns
- **ML-Powered Fraud Detection**: Uses XGBoost classifier with 0.4 fraud probability threshold
- **Multi-tier Alert System**: 
  - Suspicious activity alerts (0.4 - 0.7 confidence)
  - High confidence fraud alerts (>0.7 confidence)
- **Email Notifications**: Automated email alerts to affected users

### Technical Features
- **Kafka Integration**: Dual-topic architecture for transactions and alerts
- **MLflow Model Registry**: Automatic model loading from production stage
- **Feature Engineering Pipeline**: 
  - Haversine distance calculation
  - Rolling transaction statistics
  - Temporal feature extraction
  - Age-based grouping
- **Configurable Data Sources**: Support for both DagHub datasets and custom CSV inputs
- **Docker Containerization**: Full Docker Compose orchestration
- **Comprehensive Logging**: Rotating file handlers with configurable retention

## 📁 Project Structure

```
FraudDetectionInference/
│
├── src/
│   ├── __init__.py
│   │
│   ├── alert_system/          # Email alert functionality
│   │   ├── __init__.py
│   │   ├── send_alert.py      # Alert consumer & email sender
│   │   └── mail_template.py   # Email templates
│   │
│   ├── components/            # Data processing components
│   │   ├── __init__.py
│   │   ├── feature_engineerng.py  # Feature transformation
│   │   └── preprocess.py      # Data preprocessing
│   │
│   ├── models/                # Model artifacts
│   │   ├── __init__.py
│   │   ├── loader.py          # MLflow model loader
│   │   ├── fraud_xgboost_model.pkl
│   │   └──  preprocessor.pkl 
│   │   
│   │
│   ├── config/                # Configuration
│   │   └── __init__.py        # Environment variables & constants
│   │
│   ├── logger/                # Logging configuration
│   │   └── __init__.py
│   │
│   ├── exception/             # Custom exception handling
│   │   └── __init__.py
│   │
│   └── predicts.py            # Prediction pipeline
│
├── results/                   # Output files
│   ├── result.txt            # All predictions
│   └── fraudDetected.txt     # Fraud-only records
│
├── producer.py               # Kafka producer for transactions
├── consumer.py               # Kafka consumer for predictions
├── requirements.txt          # Python dependencies
├── Dockerfile               # Container definition
├── docker-compose.yml       # Multi-container orchestration
└── README.md
```

## 🛠️ Technology Stack

### Core Technologies
- **Python 3.10**: Primary programming language
- **Apache Kafka**: Message broker for stream processing
- **XGBoost**: Gradient boosting framework for fraud detection
- **MLflow**: Model tracking and registry
- **DagHub**: Data version control and hosting

### Libraries & Frameworks
- **pandas & numpy**: Data manipulation and numerical operations
- **scikit-learn**: Preprocessing and model utilities
- **kafka-python**: Python client for Apache Kafka
- **joblib**: Model serialization
- **smtplib**: Email delivery

### DevOps
- **Docker & Docker Compose**: Containerization and orchestration
- **Apache Kafka**: Event streaming (using official Apache image)

## 📋 Prerequisites

- Python 3.10 or higher
- Docker and Docker Compose
- DagHub account (for data access)
- Gmail account (for email alerts)
- At least 2GB RAM available for Docker containers

## 🚀 Installation

### 1. Clone the Repository

```bash
git clone https://github.com/bishal-pandey/FraudDetectionInference.git
cd FraudDetectionInference
```

### 2. Set Up Environment Variables

Create a `.env` file in the project root:

```env
# DagHub Credentials
DAGSHUB_USERNAME=your_username
DAGSHUB_TOKEN=your_token

# Email Configuration
EMAIL_SENDER=your_email@gmail.com
EMAIL_PASSWORD=your_app_password
EMAIL_RECEIVER=recipient@gmail.com

# Kafka Configuration (optional for local testing)
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC=transaction
KAFKA_ALERT_TOPIC=alertsystem

# DagHub Repository
DAGHUB_REPO_OWNER=bisalpandey9
DAGHUB_REPO_NAME=FraudDetectionTraining
```

### 3. Local Setup (Without Docker)

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Start Kafka locally (requires separate Kafka installation)
# Configure KAFKA_BOOTSTRAP_SERVERS=localhost:9092 in src/config/__init__.py
```

### 4. Docker Setup (Recommended)

```bash
# Build and start all services
docker-compose up --build

# Run in detached mode
docker-compose up -d

# View logs
docker-compose logs -f

# Stop all services
docker-compose down
```

## ⚙️ Configuration

### Key Configuration Files

#### `src/config/__init__.py`

```python
# DagHub Configuration
DAGHUB_REPO_OWNER = 'bisalpandey9'
DAGHUB_REPO_NAME = 'FraudDetectionTraining'

# MLflow Configuration
MLFLOW_TRACKING_URI = "https://dagshub.com/{owner}/{repo}.mlflow"
MLFLOW_MODEL_NAME = "FRAUD_XGBOOST"
MLFLOW_EXPERIMENT_NAME = 'Fraud_XGBoost_Experiment'

# Kafka Topics
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_TOPIC = 'transaction'
KAFKA_ALERT_TOPIC = 'alertsystem'

# Data Source
DAGSHUB_DATA_URL = "https://dagshub.com/{owner}/{repo}/raw/main/Data/fraudTest.csv"
CUSTOM_INPUT = "data/sample_data.csv"  # Optional custom data
```

### Environment Variables

The system supports environment variable overrides for all configurations, making it Docker-friendly.

## 📖 Usage

### Running the Complete System

#### Using Docker Compose (Recommended)

```bash
# Start all services (Kafka, Producer, Consumer, Alert System)
docker-compose up

# The system will:
# 1. Start Kafka broker
# 2. Create required topics (transaction, alertsystem)
# 3. Start consumer waiting for transactions
# 4. Start alert system waiting for fraud alerts
# 5. Start producer streaming transactions
```

#### Manual Execution

```bash
# Terminal 1: Start Kafka (if not using Docker)
# [Kafka installation required]

# Terminal 2: Start Consumer
python consumer.py

# Terminal 3: Start Alert System
python src/alert_system/send_alert.py

# Terminal 4: Start Producer
python producer.py
```

### Using Custom Data

To process your own transaction data:

1. Prepare a CSV file with required columns:
   - `trans_date_trans_time`, `cc_num`, `merchant`, `category`, `amt`
   - `first`, `last`, `gender`, `street`, `city`, `state`, `zip`
   - `lat`, `long`, `city_pop`, `job`, `dob`
   - `merch_lat`, `merch_long`, `trans_num`

2. Place the file in `data/sample_data.csv`

3. Update `src/config/__init__.py`:
   ```python
   CUSTOM_INPUT = "data/sample_data.csv"
   ```

4. Run the producer (it will automatically use custom data)

### Monitoring Results

```bash
# View all predictions
tail -f results/result.txt

# View fraud-only detections
tail -f results/fraudDetected.txt

# View logs
tail -f logs/*.log
```

## 🧩 Components

### 1. Producer (`producer.py`)

**Purpose**: Stream transaction data to Kafka

**Features**:
- Loads data from DagHub or custom CSV
- Simulates real-time transaction bursts
- Configurable transaction rate and patterns
- Supports exponential delay distribution

**Key Methods**:
- `_stream_data()`: Yields transactions from data source
- `simulate_realtime_transaction_with_burst()`: Simulates realistic transaction patterns
- `send_message()`: Publishes to Kafka topic

### 2. Consumer (`consumer.py`)

**Purpose**: Consume transactions and perform fraud detection

**Features**:
- Batch processing (configurable batch size)
- Real-time prediction using XGBoost model
- Forwards high-risk transactions to alert system
- Saves all predictions to results

**Processing Flow**:
```python
Kafka Message → DataFrame → Preprocess → 
Feature Engineering → Model Prediction → 
Fraud Check (>0.4) → Alert System
```

### 3. Alert System (`src/alert_system/send_alert.py`)

**Purpose**: Send email alerts for suspicious transactions

**Alert Tiers**:
- **Suspicious (0.4 - 0.7)**: "Did you make this purchase?" notification
- **High Confidence (>0.7)**: Card blocked notification

**Email Configuration**:
- Uses Gmail SMTP (smtp.gmail.com:587)
- Requires app-specific password
- HTML email templates

### 4. Prediction Pipeline (`src/predicts.py`)

**Purpose**: Orchestrate the complete prediction workflow

**Pipeline Steps**:
1. Load preprocessor and model from MLflow
2. Data preprocessing (duplicates, types, sorting)
3. Feature engineering (distance, rolling stats, temporal features)
4. Model inference
5. Return fraud probability scores

### 5. Feature Engineering (`src/components/feature_engineerng.py`)

**Generated Features**:

| Feature | Description | Type |
|---------|-------------|------|
| `distance_km` | Haversine distance between user and merchant | Numeric |
| `trans_week_day` | Day of week (0-6) | Categorical |
| `trans_month` | Month of transaction | Categorical |
| `trans_hour` | Hour of transaction | Categorical |
| `time_from_last_trans` | Seconds since previous transaction | Numeric |
| `rolling_avg_amt` | 5-transaction rolling average amount | Numeric |
| `trans_freq_1hr` | Number of transactions in past hour | Numeric |
| `age_group` | Age categorization (0-20, 20-40, 40-60, 60+) | Categorical |

**Haversine Distance Calculation**:
```python
distance = haversine(user_lat, user_lon, merchant_lat, merchant_lon)
# Returns distance in kilometers
```

### 6. Model Loader (`src/models/loader.py`)

**Purpose**: Load models from MLflow registry

**Functionality**:
- Connects to DagHub MLflow tracking server
- Loads Production-stage models
- Retrieves associated preprocessor
- Saves artifacts locally for inference

**MLflow Integration**:
```python
model_url = 'models:/FRAUD_XGBOOST/Production'
preprocessor_url = 'models:/Preprocessor/latest'
```

## 🔄 Data Flow

### Complete Transaction Processing Flow

```
1. Producer reads CSV/DagHub data
   ↓
2. Producer streams to Kafka 'transaction' topic
   ↓
3. Consumer polls 'transaction' topic (batch=100)
   ↓
4. Preprocessing: Remove duplicates, fix dtypes, drop columns
   ↓
5. Feature Engineering: Add distance, rolling stats, temporal features
   ↓
6. Model Prediction: XGBoost returns fraud probability
   ↓
7. Decision Logic:
   - If prob > 0.4: Send to 'alertsystem' topic
   - Save all predictions to results/result.txt
   ↓
8. Alert System consumes 'alertsystem' topic
   ↓
9. Email Notification:
   - If prob > 0.7: High confidence fraud alert
   - Else: Suspicious activity alert
   ↓
10. Save fraud records to results/fraudDetected.txt
```

### Kafka Topic Architecture

| Topic | Purpose | Producer | Consumer |
|-------|---------|----------|----------|
| `transaction` | Raw transaction stream | producer.py | consumer.py |
| `alertsystem` | Suspected fraud alerts | consumer.py | send_alert.py |

## 🤖 Model Details

### XGBoost Classifier

**Model Configuration**:
- Algorithm: XGBoost (Extreme Gradient Boosting)
- Task: Binary Classification (Fraud/Not Fraud)
- Output: Probability score [0, 1]
- Threshold: 0.4 (configurable)

**Features Used**:
- **Categorical**: merchant, job, state, city, category, age_group
- **Numerical**: amt, distance_km, trans_week_day, trans_month, trans_hour, time_from_last_trans, rolling_avg_amt, trans_freq_1hr

**Model Versioning**:
- Tracked in MLflow
- Deployed to 'Production' stage
- Auto-loaded from DagHub registry

### Preprocessing Pipeline

**Steps**:
1. Ordinal Encoding: merchant, job, state, city
2. One-Hot Encoding: category, age_group
3. Standard Scaling: All numerical features

**Preprocessor Storage**:
```python
# Stored in MLflow as separate artifact
preprocessor_path = 'models:/Preprocessor/latest'
```

## 📧 Alert System

### Email Templates

#### 1. Suspicious Activity Template

```
Subject: ⚠️ Did you make this purchase?

Hi {first_name},

We noticed an unusual transaction on your card:

Transaction Details:
- Transaction_id: {trans_id}
- Amount: ${amt}
- Merchant: {merchant}
- Time: {time}

This doesn't match your usual spending pattern.

Was this you?

Questions? Call us: 1-800-FRAUD-HELP
```

#### 2. High Confidence Fraud Template

```
Subject: 🚨 Your card has been blocked - Suspicious activity detected

Hi {first_name},

Fraudulent Transaction detected.
For your security, we've temporarily blocked your card.

Blocked Transaction:
- Transaction_id: {trans_id}
- Amount: ${amt}
- Merchant: {merchant}
- Time: {time}

If this WAS you: [UNBLOCK & APPROVE]
If this was NOT you: [CONFIRM FRAUD]

Need immediate help? Call 1-800-FRAUD-911
```

### Gmail Setup

To enable email alerts:

1. Enable 2-Factor Authentication on your Gmail account
2. Generate an App Password:
   - Google Account → Security → 2-Step Verification → App Passwords
   - Create password for "Mail"
3. Use the generated password in `.env` file


## 📧 Contact

**Author**: Bishal Pandey

**GitHub**: [@bishal-pandey](https://github.com/bishal-pandey)

**Project Link**: [FraudDetectionInference](https://github.com/bishal-pandey/FraudDetectionInference)

**Related Projects**:
- [FraudDetectionTraining](https://github.com/bishal-pandey/FraudDetectionTraining) - Model training pipeline


## 🔮 Future Enhancements

- [ ] Add Prometheus metrics exporter
- [ ] Implement Grafana dashboards
- [ ] Add REST API for predictions
- [ ] Support for SMS alerts
- [ ] Implement A/B testing framework
- [ ] Add model retraining pipeline
- [ ] Support for multiple fraud models
- [ ] Implement rate limiting for producers
- [ ] Add authentication for Kafka topics
- [ ] Create admin dashboard for monitoring
