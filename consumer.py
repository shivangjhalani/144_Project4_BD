import requests
import time
import sys
import os
from config import BROKERS

class Consumer:
    def __init__(self):
        self.broker_urls = [
            f"http://{config['host']}:{config['port']}" for config in BROKERS.values()
        ]
        self.current_broker = self.broker_urls[0]
        self.last_offset = 0
        self.load_offset()
        self.discover_leader()

    def discover_leader(self):
        print("Discovering leader")
        for broker_url in self.broker_urls:
            try:
                response = requests.get(f"{broker_url}/metadata/leader", timeout=2)
                if response.status_code == 200:
                    leader_info = response.json()
                    address = leader_info.get('address')
                    leader_id = leader_info.get('leader_id')
                    if address:
                        self.current_broker = address
                        print(f"Found leader: {leader_id} at {self.current_broker}")
                        return True
            except Exception:
                continue
        print("Could not find leader")
        return False

    def consume_messages(self, start_offset=0):
        try:
            response = requests.get(
                f"{self.current_broker}/consume",
                params={"offset": start_offset},
                timeout=5,
            )

            if response.status_code == 200:
                data = response.json()
                messages = data["messages"]
                hwm = data.get("hwm", -1)

                if messages:
                    print(f"\nReceived {len(messages)} message(s) (HWM: {hwm}):")
                    for msg in messages:
                        print(f"  [{msg['offset']}] {msg['message']}")
                        self.last_offset = msg["offset"] + 1
                    self.save_offset()
                else:
                    print(f"No new messages (HWM: {hwm})")

                return messages
            elif response.status_code == 403:
                print("Broker said: Not the leader, discovering new leader")
                if self.discover_leader():
                    return self.consume_messages(start_offset)
                return []
            else:
                print(f"Error: {response.status_code}")
                return []

        except requests.exceptions.ConnectionError:
            print("Connection failed, discovering leader")
            if self.discover_leader():
                return self.consume_messages(start_offset)
            return []

    def consume_all(self):
        print(f"\nReading all messages from offset {self.last_offset}")
        return self.consume_messages(self.last_offset)

    def poll_continuously(self, interval=2):
        print("CONSUMER CLIENT - Continuous Polling")
        print(f"Starting from offset: {self.last_offset}")
        print("Press Ctrl+C to stop\n")

        try:
            while True:
                self.consume_messages(self.last_offset)
                time.sleep(interval)
        except KeyboardInterrupt:
            print("\n\nStopped polling.")

    def load_offset(self):
        if os.path.exists('consumer_offset.txt'):
            with open('consumer_offset.txt', 'r') as f:
                self.last_offset = int(f.read().strip())
        else:
            self.last_offset = 0

    def save_offset(self):
        with open('consumer_offset.txt', 'w') as f:
            f.write(str(self.last_offset))

def main():
    consumer = Consumer()

    if len(sys.argv) > 1:
        command = sys.argv[1]

        if command == 'poll':
            consumer.poll_continuously()
        elif command == 'once':
            consumer.consume_all()
        elif command.isdigit():
            consumer.last_offset = int(command)
            consumer.consume_all()
        else:
            print("Usage: python consumer.py [poll|once|<offset>]")
    else:
        consumer.consume_all()

if __name__ == "__main__":
    main()

