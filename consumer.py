import json
import pandas as pd
from datetime import datetime
from itertools import chain
from kafka import KafkaConsumer, KafkaProducer

from src.config import *
from src.logger import logging
from src.predicts import PredictPipeline

class AlertProducer:
    def __init__(self):
        bootstrap_server = os.getenv('KAFKA_BOOTSTRAP_SERVERS', KAFKA_BOOTSTRAP_SERVERS)
        self.alert_kafka_topic = os.getenv('KAFKA_ALERT_TOPIC', KAFKA_ALERT_TOPIC)

        self.alert_producer = KafkaProducer(bootstrap_servers= bootstrap_server,
                                      value_serializer=lambda x: json.dumps(x).encode('utf-8'),
                                      linger_ms=20)

    def send_message(self, message):
        """Send Data to Kafta ALert system"""
        self.alert_producer.send(self.alert_kafka_topic, message)

class Consumer:
    def __init__(self):
        bootstrap_server = os.getenv('KAFKA_BOOTSTRAP_SERVERS', KAFKA_BOOTSTRAP_SERVERS)
        self.kafka_topic = os.getenv('KAFKA_TOPIC', KAFKA_TOPIC)
        self.consumer = KafkaConsumer(self.kafka_topic, bootstrap_servers=bootstrap_server,
                                      value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                                      auto_offset_reset='earliest',
                                    group_id='transaction-consumer-group')
        self.predict_pipeline = PredictPipeline()
        self.alert_producer = AlertProducer()
        os.makedirs('./results',exist_ok=True)

    def _save_results(self, data):
        try:
            # Ensure the results directory exists
            os.makedirs('./results', exist_ok=True)

            with open('./results/result.txt', 'a') as f:
                f.write(json.dumps(data) + "\n")  # Optionally add a newline for separation between entries
                
        except Exception as e:
            print(f"Error while saving results: {e}")

    def consume_messages(self, timeout=1000, max_records=100):
        """Consume messages from the Kafka topic."""
        logging.info(f"Ready to Receive the Data from {self.kafka_topic} topic")

        while True:
            records = self.consumer.poll(timeout, max_records)            
            if not records:
                continue

            batch_data = []

            for consumer_record in chain.from_iterable(records.values()):
                batch_data.append(consumer_record.value)

            #converting dict into pandas dataframe
            
            data = pd.DataFrame(batch_data)
            if 'is_fraud' in data.columns:
                data.drop(columns=['is_fraud'], inplace=True)
            
            #Performing prediction 
            probs = self.predict_pipeline.predict(data)
            user_info = data[['trans_date_trans_time' ,"cc_num", "first", 'last', 'merchant', 'amt','trans_num', "user_email"]].copy()
    
            user_info['prediction'] = probs.astype(float)
            logging.info(user_info.to_dict(orient='records'))
            self._save_results(user_info[['trans_date_trans_time', "cc_num",'amt','prediction']].to_dict(orient='records'))
            # Transaction with Fraud confidence greater than 0.4 are pass to Alert_system kafka
            send_data = user_info[user_info['prediction']>0.4]
            batch_of_alerts = send_data.to_dict(orient="records")

            #send data to Alert_system kafka
            if batch_of_alerts:
                logging.info(f'Sending the data to AlertSystem broker')
                self.alert_producer.send_message(batch_of_alerts)

consumer = Consumer()
consumer.consume_messages()
 
    
