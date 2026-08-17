import json
import random
import time
import os
from datetime import datetime, timedelta
from kafka import KafkaProducer
from faker import Faker
import uuid
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

fake = Faker()


class TransactionProducer:
    def __init__(self):
        bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda v: v.encode('utf-8') if v else None,
            retries=5,
            acks='all'
        )
        self.topic = 'transactions'

        self.merchants = ['Amazon', 'Walmart', 'Target', 'BestBuy', 'Starbucks',
                          'Uber', 'Netflix', 'Apple Store', 'Spotify', 'Etsy',
                          'Costco', 'Home Depot', 'Macy\'s', 'Nike', 'Sephora']

        self.users = self._generate_user_base(100)
        logger.info(f"Initialized producer with {len(self.users)} users")

    def _generate_user_base(self, n):
        users = {}
        for i in range(n):
            user_id = f"user_{uuid.uuid4().hex[:8]}"
            users[user_id] = {
                'avg_spend': random.uniform(20, 500),
                'countries': [fake.country_code() for _ in range(random.randint(1, 3))],
                'typical_hours': sorted(random.sample(range(6, 23), random.randint(8, 12))),
                'velocity': random.randint(3, 15),
                'trust_score': random.uniform(0.5, 1.0)
            }
        return users

    def generate_transaction(self, user_id=None):
        if not user_id:
            user_id = random.choice(list(self.users.keys()))

        user = self.users[user_id]

        # Base transaction
        transaction = {
            'transaction_id': str(uuid.uuid4()),
            'user_id': user_id,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'event_time': int(datetime.utcnow().timestamp() * 1000),
            'amount': round(random.gauss(user['avg_spend'], 50), 2),
            'currency': 'USD',
            'merchant': random.choice(self.merchants),
            'location': random.choice(user['countries']),
            'payment_method': random.choice(['credit_card', 'debit_card', 'paypal', 'crypto']),
            'card_last4': str(random.randint(1000, 9999)),
            'device_id': f"device_{random.randint(1, 100)}",
            'ip_address': fake.ipv4()
        }

        # Ensure amount is positive
        transaction['amount'] = max(0.01, transaction['amount'])

        # Introduce fraud patterns (3% chance)
        if random.random() < 0.03:
            fraud_type = random.choice(['amount_spike', 'location_mismatch', 'velocity'])

            if fraud_type == 'amount_spike':
                transaction['amount'] = round(random.uniform(1000, 10000), 2)
                transaction['fraud_type'] = 'amount_spike'
                transaction['fraud_score'] = random.uniform(0.7, 0.95)

            elif fraud_type == 'location_mismatch':
                transaction['location'] = random.choice(['RU', 'CN', 'NG', 'VN'])
                transaction['fraud_type'] = 'location_mismatch'
                transaction['fraud_score'] = random.uniform(0.6, 0.9)

            elif fraud_type == 'velocity':
                transaction['velocity_flag'] = True
                transaction['fraud_type'] = 'velocity'
                transaction['fraud_score'] = random.uniform(0.5, 0.8)

        # Random late data (simulate out-of-order events)
        if random.random() < 0.05:
            delay = random.randint(1, 60)
            transaction['event_time'] = int((datetime.utcnow() - timedelta(seconds=delay)).timestamp() * 1000)

        return transaction

    def run(self):
        interval = float(os.getenv('PRODUCE_INTERVAL', '0.5'))
        logger.info(f"Starting producer on topic: {self.topic} with interval {interval}s")

        while True:
            try:
                user_id = random.choice(list(self.users.keys()))
                transaction = self.generate_transaction(user_id)

                future = self.producer.send(
                    self.topic,
                    value=transaction,
                    key=transaction['user_id']
                )
                result = future.get(timeout=10)

                if transaction.get('fraud_type'):
                    logger.warning(
                        f"🚨 FRAUD: {transaction['transaction_id'][:8]} - ${transaction['amount']} - {transaction['fraud_type']}")
                else:
                    logger.debug(f"✅ Normal: {transaction['transaction_id'][:8]} - ${transaction['amount']}")

                # Occasionally send burst of transactions for velocity testing
                if random.random() < 0.1:
                    for _ in range(random.randint(2, 5)):
                        burst_tx = self.generate_transaction(user_id)
                        burst_tx['event_time'] = int((datetime.utcnow() + timedelta(seconds=_)).timestamp() * 1000)
                        self.producer.send(self.topic, value=burst_tx, key=user_id)
                        time.sleep(0.01)

                time.sleep(interval)

            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error(f"Error: {e}")
                time.sleep(5)

        self.producer.flush()
        self.producer.close()


if __name__ == "__main__":
    producer = TransactionProducer()
    producer.run()