import json
import logging

import json
class DefaultEncoder(json.JSONEncoder):
    def default(self, obj):
        return super().default(obj)

from kafka import KafkaProducer
import os
from dotenv import load_dotenv
load_dotenv()
print(os.environ['PRODUCER_SERVER'])
logger = logging.getLogger(__name__)
def get_producer():
    return KafkaProducer(
        bootstrap_servers=os.environ['PRODUCER_SERVER'],
        value_serializer=lambda data: json.dumps(data, cls=DefaultEncoder).encode('utf-8')
    )

class Producer:
    def __init__(self):
        self.producer = get_producer()
    def send(self, topic: str, message: any):
        try:
            self.producer.send(topic, value=message)
            self.producer.flush()
            logger.info(f"Message sent to topic: {topic}: {message}")
        except Exception as e:
            logger.error(f"Error sending message to {topic}: {str(e)}")
            raise
        finally:
            if self.producer:
                self.producer.close()


def send_message(topic: str, message: any):
    producer = Producer()
    producer.send(topic, message)



if __name__=="__main__":
    send_message('people','hi i am sending through python script')
