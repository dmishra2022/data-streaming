import json
import os
from kafka import KafkaConsumer
import logging
from datetime import datetime
from collections import defaultdict

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class AlertConsumer:
    def __init__(self):
        bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.consumer = KafkaConsumer(
            'fraud-alerts',
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='alert-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        self.alerts = []
        self.statistics = defaultdict(int)
        logger.info("Alert Consumer initialized")

    def process_alert(self, alert):
        """Process and store alert"""
        alert_level = 'HIGH' if alert['fraud_score'] > 0.7 else 'MEDIUM'

        alert['received_at'] = datetime.utcnow().isoformat()
        alert['alert_level'] = alert_level

        # Store alert
        self.alerts.append(alert)
        self.statistics[alert_level] += 1

        # Log detailed alert
        logger.warning(f"""
        ╔══════════════════════════════════════════════════════════════╗
        ║  🚨 FRAUD ALERT DETECTED 🚨                                 ║
        ╠══════════════════════════════════════════════════════════════╣
        ║  Transaction: {alert['transaction_id'][:8]}...                    ║
        ║  User:        {alert['user_id'][:12]}...                         ║
        ║  Amount:      ${alert['amount']:,.2f}                            ║
        ║  Merchant:    {alert['merchant']}                               ║
        ║  Location:    {alert['location']}                               ║
        ║  Device:      {alert.get('device_id', 'N/A')}                   ║
        ║  Flags:       {alert['fraud_flags']}                            ║
        ║  Score:       {alert['fraud_score']:.2f}                        ║
        ║  Level:       {alert['alert_level']}                            ║
        ║  Time:        {alert['event_timestamp']}                        ║
        ╚══════════════════════════════════════════════════════════════╝
        """)

        # Store in local "database"
        self._save_to_db(alert)

        # Keep only last 1000 alerts
        if len(self.alerts) > 1000:
            self.alerts = self.alerts[-1000:]

    def _save_to_db(self, alert):
        """Simulate database storage"""
        # In production, insert into PostgreSQL/Elasticsearch
        # For now, just write to file
        with open('alerts.jsonl', 'a') as f:
            f.write(json.dumps(alert) + '\n')

    def run(self):
        logger.info("Alert Consumer started. Waiting for fraud alerts...")
        logger.info(f"Statistics: {dict(self.statistics)}")

        try:
            for message in self.consumer:
                alert = message.value
                self.process_alert(alert)

        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
            self.print_summary()
        finally:
            self.consumer.close()

    def print_summary(self):
        logger.info(f"""
        ╔══════════════════════════════════════════════════════════════╗
        ║  SUMMARY: Fraud Detection Results                            ║
        ╠══════════════════════════════════════════════════════════════╣
        ║  Total Alerts: {len(self.alerts)}                                ║
        ║  HIGH Level:   {self.statistics['HIGH']}                         ║
        ║  MEDIUM Level: {self.statistics['MEDIUM']}                      ║
        ╚══════════════════════════════════════════════════════════════╝
        """)


if __name__ == "__main__":
    consumer = AlertConsumer()
    consumer.run()