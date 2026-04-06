import os
#Dagshub 
DAGHUB_REPO_OWNER = os.getenv('DAGHUB_REPO_OWNER','bisalpandey9')
DAGHUB_REPO_NAME = os.getenv('DAGHUB_REPO_NAME','FraudDetectionTraining')

DUMMY_EMAIL = "bisalpandey9@gmail.com"

#MLFLOW 
MLFLOW_EXPERIMENT_NAME = 'Fraud_XGBoost_Experiment'
MLFLOW_TRACKING_URI = f"https://dagshub.com/{DAGHUB_REPO_OWNER}/{DAGHUB_REPO_NAME}.mlflow"
MLFLOW_MODEL_NAME = "FRAUD_XGBOOST"

#Kafka server
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'  #when not running using docker compose localhost:9092 
KAFKA_TOPIC = 'transaction'
KAFKA_ALERT_TOPIC = "alertsystem"

#Data source
DAGSHUB_DATA_URL = f"https://dagshub.com/{DAGHUB_REPO_OWNER}/{DAGHUB_REPO_NAME}/raw/main/Data/fraudTest.csv"
CUSTOM_INPUT = "data/sample_data.csv"


