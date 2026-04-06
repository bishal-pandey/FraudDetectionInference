import os
import json
import smtplib
import pandas as pd
from logger import logging
from itertools import chain
from kafka import KafkaConsumer
from email.mime.text import MIMEText
from mail_template import MailTemplate
import time
from src.config import *

class AlertSystem():
    def __init__(self):
        self.template = MailTemplate()
        self.sender = os.getenv('EMAIL_SENDER')
        self.password = os.getenv('EMAIL_PASSWORD')
        self.receiver = os.getenv('EMAIL_RECEIVER')

    def _save_results(self, data):
        """Save the Information about fraudlant transactions."""
        try:
            # Ensure the results directory exists
            os.makedirs('./results', exist_ok=True)

            with open('./results/fraudDetected.txt', 'a') as f:
                f.write(json.dumps(data) + "\n")  # Optionally add a newline for separation between entries
                
        except Exception as e:
            print(f"Error while saving results: {e}")

    def send_email(self, data):
        try:
            if data['prediction'] > 0.70:
                logging.info(f"Sending the High Confidence fraud alert Email to {data['first']} {data['last']}.")
                subject, body = self.template.high_confidence(data['first'], data['trans_num'],data['amt'], data['merchant'], data['trans_date_trans_time'])
                data['status'] = "HighConfidence"
                self._save_results(data)
            else:
                logging.info(f"Sending the High Confidence fraud alert Email to {data['first']} {data['last']}.")
                subject, body = self.template.suspicious(data['first'], data['trans_num'], data['amt'], data['merchant'], data['trans_date_trans_time'])
                data['status'] = "Suspicious"
                self._save_results(data)

            msg = MIMEText(body)
            msg['Subject'] = subject
            msg['From'] = self.sender
            msg['To'] = data['user_email']

            with smtplib.SMTP("smtp.gmail.com", 587) as server:
                server.starttls()
                server.login(self.sender, self.password)
                server.send_message(msg)
                logging.info("Email send successfully..........")
                time.sleep(3)
        
        except Exception as e:
            print("Error occur in Alert_system: ", e)

class KConsumer():
    def __init__(self):
        bootstrap_server = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.alert_kafka_topic = os.getenv('KAFKA_ALERT_TOPIC', 'alertsystem')

        self.alert_consumer = KafkaConsumer(self.alert_kafka_topic, bootstrap_servers=bootstrap_server,
                                      value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                                      auto_offset_reset='earliest',
                                    group_id='alert-system-consumer-group')
        
        self.alert_system = AlertSystem()

    def consume_message(self, timeout_ms=50, max_records=100):
        logging.info(f'Ready to Receive the message from {self.alert_kafka_topic} topic producer')
        while True:
            records = self.alert_consumer.poll(timeout_ms, max_records)
            if not records:
                continue

            # iterate through each meassage and pass to alert system
            for consumer_record in chain.from_iterable(records.values()):
                for record in consumer_record.value:
                    self.alert_system.send_email(record)
    
consumer = KConsumer()
logging.info('Alert system is ready to receive the data')
consumer.consume_message()