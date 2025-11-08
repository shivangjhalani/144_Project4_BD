import requests
import time
import sys
from config import BROKERS

class Producer:
    def __init__(self):
        self.broker_urls = [
            f"http://{config['host']}:{config['port']}"
            for config in BROKERS.values()
        ]
        self.current_leader = self.broker_urls[0]
        self.discover_leader()

    def discover_leader(self):
        print("Discovering leader...")

        for broker_url in self.broker_urls:
            try:
                response = requests.get(f"{broker_url}/metadata/leader", timeout=2)
                if response.status_code == 200:
                    leader_info = response.json()
                    if leader_info.get('address'):
                        self.current_leader = leader_info['address']
                        print(f"Found leader: {leader_info.get('leader_id', 'unknown')} at {self.current_leader}")
                        return True
            except Exception:
                continue

        print("Could not find leader")
        return False

    def send_message(self, message):
        max_retries = 2

        for attempt in range(max_retries):
            try:
                print(f"\nSending: '{message}' to {self.current_leader}")

                response = requests.post(
                    f"{self.current_leader}/produce",
                    json={'message': message},
                    timeout=5
                )

                if response.status_code == 200:
                    result = response.json()
                    print(f"Success! Offset: {result['offset']}")
                    return result
                elif response.status_code == 403:
                    print("Broker said: Not the leader")
                    if self.discover_leader():
                        continue
                    time.sleep(1)
                elif 500 <= response.status_code < 600:
                    print(f"Server error {response.status_code}, retrying...")
                    time.sleep(1)
                    continue
                else:
                    print(f"Error: {response.status_code}")
                    return None

            except requests.exceptions.ConnectionError:
                print(f"Connection failed (attempt {attempt + 1}/{max_retries})")
                if self.discover_leader():
                    continue
                time.sleep(1)

        print("Failed after all retries")
        return None

def main():
    producer = Producer()

    if len(sys.argv) > 1:
        for message in sys.argv[1:]:
            producer.send_message(message)
            time.sleep(0.5)
    else:
        print("PRODUCER CLIENT")
        print("Type messages to send (or 'quit' to exit)\n")

        while True:
            try:
                message = input("Message: ").strip()

                if message.lower() in ['quit', 'exit', 'q']:
                    break

                if message:
                    producer.send_message(message)

            except KeyboardInterrupt:
                print("\n\nExiting")
                break

if __name__ == '__main__':
    main()


