from flask import Flask
import redis
import sys
from config import BROKERS, REDIS_HOST, REDIS_PORT

class Broker:
    def __init__(self, broker_id):
        self.broker_id = broker_id
        self.config = BROKERS[broker_id]
        self.port = self.config['port']
        self.log_file = self.config['log_file']
        
        self.redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        
        self.app = Flask(__name__)
        
    def run(self):
        print(f"Starting {self.broker_id} on port {self.port}")
        self.app.run(host='0.0.0.0', port=self.port)

def main():
    if len(sys.argv) != 2:
        print("Usage: python broker.py <broker_id>")
        sys.exit(1)
    
    broker_id = sys.argv[1]
    broker = Broker(broker_id)
    broker.run()

if __name__ == '__main__':
    main()

