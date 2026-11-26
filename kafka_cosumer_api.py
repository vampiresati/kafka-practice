
import logging
import os
import json

from dotenv import load_dotenv
from fastapi import FastAPI
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

load_dotenv(verbose=True)

app = FastAPI()

consumer = KafkaConsumer(
    group_id=os.environ['CONSUMER_GROUP_NAME'],
    bootstrap_servers=os.environ['BOOTSTRAP_SERVERS_CONSUMER'],
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    key_deserializer=lambda x: x.decode('utf-8') if x else None,
    auto_offset_reset='earliest',
    enable_auto_commit=True
)
consumer.subscribe(
    topics=[os.environ['TOPICS_PEOPLE_ADV_NAME']]
)

for message in consumer:
    print(
        f"Topic: {message.topic}, "
        f"Partition: {message.partition}, "
        f"Offset: {message.offset}, "
        f"Key: {message.key}, "
        f"Value: {message.value}"
    )
