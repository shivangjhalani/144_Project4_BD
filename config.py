import os

BROKER1_HOST = os.getenv('BROKER1_HOST', 'localhost')
BROKER2_HOST = os.getenv('BROKER2_HOST', 'localhost')
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))

BROKERS = {
    'broker1': {
        'host': BROKER1_HOST,
        'port': 5001,
        'log_file': 'logs/broker1.log'
    },
    'broker2': {
        'host': BROKER2_HOST,
        'port': 5002,
        'log_file': 'logs/broker2.log'
    }
}

LEASE_DURATION = 10
HEARTBEAT_INTERVAL = 5

REPLICATION_TIMEOUT = 3

