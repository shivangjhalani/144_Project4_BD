from flask import Flask, request, jsonify
import redis
import sys
import os
import threading
import time
import requests
from config import BROKERS, REDIS_HOST, REDIS_PORT, LEASE_DURATION, HEARTBEAT_INTERVAL, REPLICATION_TIMEOUT

class Broker:
    def __init__(self, broker_id):
        self.broker_id = broker_id
        self.config = BROKERS[broker_id]
        self.port = self.config['port']
        self.log_file = self.config['log_file']

        self.redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

        self.is_leader = False
        self.running = True
        self.current_offset = 0
        self.initialize_log()

        self.app = Flask(__name__)
        self.setup_routes()

        self.sync_with_cluster_on_startup()
        self.try_acquire_leadership()
        self.start_background_threads()

    def initialize_log(self):
        if os.path.exists(self.log_file):
            with open(self.log_file, 'r') as f:
                lines = f.readlines()
                if lines:
                    last_line = lines[-1]
                    self.current_offset = int(last_line.split('|')[0]) + 1
                else:
                    self.current_offset = 0
        else:
            open(self.log_file, 'w').close()
            self.current_offset = 0

        redis_hwm = self.redis_client.get('hwm')
        if redis_hwm is not None:
            redis_hwm = int(redis_hwm)
            if self.current_offset <= redis_hwm:
                print(f"WARNING: Offset ({self.current_offset}) <= Redis HWM ({redis_hwm})")

        print(f"[{self.broker_id}] Initialized with offset: {self.current_offset}")

    def setup_routes(self):
        @self.app.route('/produce', methods=['POST'])
        def produce():
            return self.handle_produce(request)

        @self.app.route('/consume', methods=['GET'])
        def consume():
            return self.handle_consume(request)

        @self.app.route('/internal/replicate', methods=['POST'])
        def replicate():
            return self.handle_replicate(request)

        @self.app.route('/internal/fetch', methods=['GET'])
        def internal_fetch():
            return self.handle_internal_fetch(request)

        @self.app.route('/metadata/leader', methods=['GET'])
        def get_leader():
            return self.handle_get_leader()

        @self.app.route('/health', methods=['GET'])
        def health():
            return jsonify({'status': 'ok', 'broker_id': self.broker_id, 'is_leader': self.is_leader})

    def handle_produce(self, request):
        if not self.is_leader:
            print(f"[{self.broker_id}] Rejecting write - not leader")
            leader_info = self.get_leader_info()
            return jsonify({'error': 'Not the leader', 'leader': leader_info}), 403

        data = request.json
        message = data.get('message')
        if not message:
            return jsonify({'error': 'No message'}), 400

        print(f"[{self.broker_id}] Received message: {message}")
        offset = self.write_to_log(message)
        print(f"[{self.broker_id}] Written to local log at offset {offset}")

        follower_acked = self.replicate_to_follower(offset, message)

        if follower_acked:
            self.redis_client.set('hwm', offset)
            print(f"[{self.broker_id}] Updated HWM to {offset}")
            return jsonify({'status': 'success', 'offset': offset, 'replicated': True}), 200
        else:
            print(f"[{self.broker_id}] WARNING: Follower replication failed!")
            return jsonify({'status': 'success', 'offset': offset, 'replicated': False}), 200

    def handle_consume(self, request):
        start_offset = int(request.args.get('offset', 0))
        hwm = self.redis_client.get('hwm')
        hwm = int(hwm) if hwm else -1

        print(f"[{self.broker_id}] Consumer requesting from offset {start_offset}, HWM is {hwm}")

        messages = []

        if os.path.exists(self.log_file):
            with open(self.log_file, 'r') as f:
                for line in f:
                    if line.strip():
                        parts = line.strip().split('|', 1)
                        offset = int(parts[0])
                        msg = parts[1] if len(parts) > 1 else ''
                        if offset >= start_offset and offset <= hwm:
                            messages.append({'offset': offset, 'message': msg})

        return jsonify({'messages': messages, 'hwm': hwm})

    def write_to_log(self, message):
        offset = self.current_offset
        with open(self.log_file, 'a') as f:
            f.write(f"{offset}|{message}\n")
            f.flush()
        self.current_offset += 1
        return offset

    def write_to_log_at_offset(self, offset, message):
        with open(self.log_file, 'a') as f:
            f.write(f"{offset}|{message}\n")
            f.flush()
        if offset >= self.current_offset:
            self.current_offset = offset + 1

    def read_message_at_offset(self, target_offset):
        if not os.path.exists(self.log_file):
            return None
        with open(self.log_file, 'r') as f:
            for line in f:
                if line.strip():
                    parts = line.strip().split('|', 1)
                    if len(parts) == 2:
                        try:
                            offset = int(parts[0])
                        except ValueError:
                            continue
                        if offset == target_offset:
                            return parts[1]
        return None

    def read_messages_from_offset(self, start_offset, end_offset=None):
        messages = []
        if not os.path.exists(self.log_file):
            return messages
        with open(self.log_file, 'r') as f:
            for line in f:
                if not line.strip():
                    continue
                parts = line.strip().split('|', 1)
                if len(parts) < 2:
                    continue
                try:
                    offset = int(parts[0])
                except ValueError:
                    continue
                if offset < start_offset:
                    continue
                if end_offset is not None and offset > end_offset:
                    break
                messages.append({'offset': offset, 'message': parts[1]})
        return messages

    def replicate_to_follower(self, offset, message):
        follower_id = 'broker2' if self.broker_id == 'broker1' else 'broker1'
        follower_config = BROKERS[follower_id]
        follower_url = f"http://{follower_config['host']}:{follower_config['port']}/internal/replicate"

        try:
            response = requests.post(
                follower_url,
                json={'offset': offset, 'message': message},
                timeout=REPLICATION_TIMEOUT
            )
            if response.status_code == 200:
                print(f"[{self.broker_id}] Follower ACKed offset {offset}")
                return True
            return False
        except Exception as e:
            print(f"[{self.broker_id}] Replication failed: {e}")
            return False

    def handle_replicate(self, request):
        if self.is_leader:
            print(f"[{self.broker_id}] Rejecting replication - I am leader!")
            return jsonify({'error': 'I am the leader'}), 400

        data = request.json
        offset = data.get('offset')
        message = data.get('message')

        print(f"[{self.broker_id}] Received replication: offset={offset}, message={message}")
        self.write_to_log_at_offset(offset, message)

        return jsonify({'status': 'ack', 'offset': offset}), 200

    def handle_internal_fetch(self, request):
        if not self.is_leader:
            print(f"[{self.broker_id}] Rejecting internal fetch - not leader")
            return jsonify({'error': 'Not the leader'}), 400
        try:
            start_offset = int(request.args.get('start_offset', 0))
        except (TypeError, ValueError):
            return jsonify({'error': 'Invalid start_offset'}), 400
        end_param = request.args.get('end_offset')
        end_offset = None
        if end_param is not None:
            try:
                end_offset = int(end_param)
            except (TypeError, ValueError):
                return jsonify({'error': 'Invalid end_offset'}), 400
        messages = self.read_messages_from_offset(start_offset, end_offset)
        return jsonify({
            'messages': messages,
            'leader_end_offset': self.current_offset - 1
        }), 200

    def get_leader_info(self):
        leader_lease = self.redis_client.get('leader_lease')
        if leader_lease:
            leader_config = BROKERS[leader_lease]
            return {
                'leader_id': leader_lease,
                'address': f"http://{leader_config['host']}:{leader_config['port']}"
            }
        return {'leader_id': None, 'address': None}

    def handle_get_leader(self):
        return jsonify(self.get_leader_info())

    def try_acquire_leadership(self):
        redis_hwm = self.redis_client.get('hwm')
        if redis_hwm is not None:
            redis_hwm = int(redis_hwm)
            if self.current_offset <= redis_hwm:
                print(f"[{self.broker_id}] Cannot become leader: behind HWM")
                print(f"[{self.broker_id}] My offset: {self.current_offset}, HWM: {redis_hwm}")
                return False

        current_leader = self.redis_client.get('leader_lease')
        if current_leader == self.broker_id:
            ttl = self.redis_client.ttl('leader_lease')
            if ttl > 0:
                self.redis_client.expire('leader_lease', LEASE_DURATION)
                self.is_leader = True
                print(f"[{self.broker_id}] RECLAIMED LEADERSHIP")
                return

        success = self.redis_client.setnx('leader_lease', self.broker_id)
        if success:
            self.redis_client.expire('leader_lease', LEASE_DURATION)
            self.is_leader = True
            print(f"[{self.broker_id}] ACQUIRED LEADERSHIP")
        else:
            current_leader = self.redis_client.get('leader_lease')
            print(f"[{self.broker_id}] Leadership held by {current_leader}")

    def start_background_threads(self):
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()
        threading.Thread(target=self.monitor_leadership, daemon=True).start()

    def heartbeat_loop(self):
        while self.running:
            if self.is_leader:
                self.redis_client.set('leader_lease', self.broker_id, ex=LEASE_DURATION)
                print(f"[{self.broker_id}] Heartbeat sent")
            time.sleep(HEARTBEAT_INTERVAL)

    def monitor_leadership(self):
        while self.running:
            if not self.is_leader:
                leader_lease = self.redis_client.get('leader_lease')
                if leader_lease is None:
                    print(f"[{self.broker_id}] Leader lease expired! Attempting takeover")
                    self.try_acquire_leadership()
            time.sleep(2)

    def sync_with_cluster_on_startup(self):
        print(f"[{self.broker_id}] Syncing with cluster")
        redis_hwm = self.redis_client.get('hwm')
        if redis_hwm is not None:
            redis_hwm = int(redis_hwm)
            if self.current_offset > redis_hwm + 1:
                print(f"[{self.broker_id}] Ahead of HWM! Truncating")
                self.truncate_log_to_offset(redis_hwm + 1)

        # Try to catch up to the current leader's end offset (beyond HWM) if possible
        for attempt in range(5):
            if self.catch_up_from_peer(self.current_offset, None):
                print(f"[{self.broker_id}] Successfully caught up (startup)!")
                break
            if attempt < 4:
                wait_time = 2 ** attempt
                print(f"[{self.broker_id}] Retry {attempt + 1}/5 in {wait_time}s")
                time.sleep(wait_time)

    def catch_up_from_peer(self, start_offset, end_offset):
        leader_id = self.redis_client.get('leader_lease')
        if not leader_id or leader_id == self.broker_id:
            return False
        peer_config = BROKERS.get(leader_id)
        if not peer_config:
            return False
        peer_url = f"http://{peer_config['host']}:{peer_config['port']}"

        try:
            response = requests.get(
                f"{peer_url}/internal/fetch",
                params={'start_offset': start_offset},
                timeout=REPLICATION_TIMEOUT
            )

            if response.status_code == 200:
                data = response.json()
                messages = data.get('messages', [])
                max_replicated = None

                if messages:
                    print(f"[{self.broker_id}] Caught up {len(messages)} messages from {leader_id}")
                    for msg in messages:
                        offset = int(msg['offset'])
                        if end_offset is None or offset <= end_offset:
                            self.write_to_log_at_offset(offset, msg['message'])
                            max_replicated = offset if (max_replicated is None or offset > max_replicated) else max_replicated
                    if max_replicated is not None:
                        current_hwm = self.redis_client.get('hwm')
                        current_hwm = int(current_hwm) if current_hwm is not None else -1
                        if max_replicated > current_hwm:
                            self.redis_client.set('hwm', max_replicated)
                            print(f"[{self.broker_id}] Updated HWM to {max_replicated} after catch-up")
                    return True
                return False
            return False
        except Exception as e:
            print(f"[{self.broker_id}] Catch-up failed: {e}")
            return False

    def truncate_log_to_offset(self, target_offset):
        if not os.path.exists(self.log_file):
            return

        with open(self.log_file, 'r') as f:
            lines = f.readlines()

        kept_lines = []
        for line in lines:
            if line.strip():
                offset = int(line.split('|')[0])
                if offset < target_offset:
                    kept_lines.append(line)

        with open(self.log_file, 'w') as f:
            f.writelines(kept_lines)

        self.current_offset = target_offset
        print(f"[{self.broker_id}] Truncated to offset {target_offset}")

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

