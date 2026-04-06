import csv
from datetime import datetime
import json
import logging
import os
import random
import time
import dagshub
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import pandas as pd
import requests
from src.config import *
from src.logger import logging

class StreamData:
    def __init__(self):
        # Fallback to hardcoded configs if Docker ENV is not present
        bootstrap_server = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", KAFKA_BOOTSTRAP_SERVERS
        )
        self.kafka_topic = os.getenv("KAFKA_TOPIC", KAFKA_TOPIC)
        self.dagshub_token = os.getenv("DAGSHUB_TOKEN")

        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_server,
            value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        )

    def send_message(self, topic, message):
        """Send a message to the specified Kafka topic."""
        self.producer.send(topic, value=message)
        self.producer.flush()

    def _stream_data(self, url, custom_input_path):
        """Stream Data from Dagshub.
        url: Dagshub Data URL
        custom_input: custom_data when you do not want to perform prediction on
        Dagshub data.
        """
        if custom_input_path is not None:
            custom_input = pd.read_csv(custom_input_path)
            custom_input["user_email"] = DUMMY_EMAIL
            custom_input = custom_input.to_dict(orient="records")
            for row in custom_input:
                yield row
            return 
              # Stop execution here if we are yielding custom input!

        headers = {"Authorization": f"Bearer {self.dagshub_token}"}
        with requests.get(url, headers=headers, stream=True) as response:
            lines = (
                line.decode("utf-8") for line in response.iter_lines() if line
            )
            reader = csv.DictReader(lines)
            for row in reader:
                row["user_email"] = DUMMY_EMAIL
                yield row

    def simulate_realtime_transaction_with_burst(
        self, stream, num_transaction=None
    ):
        """Simulate real-time streaming by yielding bursts of messages."""
        if num_transaction is None:
            num_transaction = random.randint(100, 5000)
        count = 0
        while count < num_transaction:
            is_burst = random.random() < 0.2
            if is_burst:
                burst_size = random.randint(2, 10)

                for _ in range(burst_size):
                    transaction = next(stream)
                    self.send_message(self.kafka_topic, transaction)
                    delay = random.uniform(0.01, 0.04)
                    time.sleep(delay)
                    count += 1
            else:
                transaction = next(stream)
                self.send_message(self.kafka_topic, transaction)
                delay = random.expovariate(0.8)
                delay = min(delay, 10)
                time.sleep(delay)
                count += 1

    def simulate_realtime_transaction_without_burst(self, stream):
        """Execute this function when No. of transaction are less than

        min_num_transaction.

        """
        while True:
            try:
                transaction = next(stream)
                self.send_message(self.kafka_topic, transaction)
                time.sleep(0.3)
            except StopIteration:
                print("Stream ended. Restarting...")
                

dataStream = StreamData()

num_transactions = 200
logging.info("Transaction topic producer started sending data to Kafka")

if CUSTOM_INPUT:
    stream = dataStream._stream_data(DAGSHUB_DATA_URL, CUSTOM_INPUT)
    # FIXED: Removed the extra num_transactions parameter
    dataStream.simulate_realtime_transaction_without_burst(stream)
else:
    stream = dataStream._stream_data(DAGSHUB_DATA_URL)
    dataStream.simulate_realtime_transaction_with_burst(
        stream, num_transactions
    )

logging.info("Transaction topic producer sent all available data")