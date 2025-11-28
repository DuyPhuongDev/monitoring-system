"""
Kafka Client - Producer và Consumer cho gRPC Server
"""
import json
import threading
from confluent_kafka import Producer, Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic


class KafkaClient:
    """
    Wrapper cho Kafka Producer và Consumer
    """
    
    def __init__(self, bootstrap_servers, metrics_topic="monitoring-metrics", commands_topic="monitoring-commands", commands_results_topic="monitoring-command-results"):
        
        self.bootstrap_servers = bootstrap_servers
        self.metrics_topic = metrics_topic
        self.commands_topic = commands_topic
        self.commands_results_topic = commands_results_topic
        
        self._ensure_topic(self.metrics_topic, num_partitions=2, replication_factor=1)
        self._ensure_topic(self.commands_topic, num_partitions=1, replication_factor=1)
        self._ensure_topic(self.commands_results_topic, num_partitions=1, replication_factor=1)
        
        # Producer cho metrics, status_node
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers
        })
        
        # Consumer cho commands
        self.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': 'grpc-server-group',
            'auto.offset.reset': 'latest'
        })
        
        self.consumer.subscribe([commands_topic])
        
        print(f"[Kafka] Connected to {bootstrap_servers}")
        print(f"[Kafka] Producer → {metrics_topic}")
        print(f"[Kafka] Consumer ← {commands_topic}")
    
    def _ensure_topic(self, topic_name, num_partitions=3, replication_factor=1):
        admin = AdminClient({'bootstrap.servers': self.bootstrap_servers})

        topics = admin.list_topics(timeout=5).topics
        if topic_name in topics:
            print(f"[Kafka] Topic '{topic_name}' đã tồn tại")
            return

        new_topic = NewTopic(topic_name, num_partitions=num_partitions, replication_factor=replication_factor)
        fs = admin.create_topics([new_topic])

        for t, f in fs.items():
            try:
                f.result()
                print(f"[Kafka] Topic '{t}' tạo thành công")
            except Exception as e:
                print(f"[Kafka] Tạo topic lỗi: {e}")
    
    def send_metrics(self, hostname, metrics_data):
        """
        Gửi metrics data lên Kafka
        metrics_data: {
            hostname: str,
            metrics: List[{
                time: int,
                metric: str,
                value: float
            }]
        }
        """
        
        # for metric in metrics_data:
        #     message = {
        #         'time': metric.time,
        #         'hostname': metric.hostname,
        #         'metric': metric.metric,
        #         'value': metric.value
        #     }
            
        #     # Serialize to JSON
        #     msg_json = json.dumps(message)
            
        #     # Send to Kafka
        #     self.producer.produce(
        #         self.metrics_topic,
        #         value=msg_json.encode('utf-8'),
        #         key=hostname.encode('utf-8'),
        #         callback=self._delivery_callback
        #     )
        
        metrics_list = [
            {
                'time': m.time,
                'metric': m.metric,
                'value': m.value
            }
            for m in metrics_data
        ]
        message = {
            'hostname': hostname,
            'metrics': metrics_list
        }
        # Serialize to JSON
        msg_json = json.dumps(message)
        
        # Send to Kafka
        self.producer.produce(
            self.metrics_topic,
            value=msg_json.encode('utf-8'),
            key=hostname.encode('utf-8'),
            callback=self._delivery_callback
        )
        
        # Trigger delivery
        self.producer.poll(0)
    
    def send_command_result(self, command_result):
        """
        Gửi command result lên Kafka
        """
        message = {
            'command_id': command_result.command_id,
            'hostname': command_result.hostname,
            'exit_code': command_result.exit_code,
            'output': command_result.output
        }
        
        # Serialize to JSON
        msg_json = json.dumps(message)
        
        # Send to Kafka
        self.producer.produce(
            self.commands_results_topic,
            value=msg_json.encode('utf-8'),
            key=command_result.hostname.encode('utf-8'),
            callback=self._delivery_callback
        )
        
        # Trigger delivery
        self.producer.poll(0)
    
    def _delivery_callback(self, err, msg):
        """Callback khi message được deliver"""
        if err:
            print(f"[Kafka] Delivery failed: {err}")
        else:
            print(f"[Kafka] Delivered to {msg.topic()}")
    
    def poll_commands(self, timeout=1.0):
        """
        Poll commands từ Kafka
        Args:
            timeout (float): timeout in seconds
        Returns:
            dict hoặc None: command data
        """
        msg = self.consumer.poll(timeout)
        
        if msg is None:
            return None
        
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                return None
            else:
                print(f"[Kafka] Consumer error: {msg.error()}")
                return None
        
        try:
            command_data = json.loads(msg.value().decode('utf-8'))
            return command_data
        except json.JSONDecodeError:
            print(f"[Kafka] Invalid JSON: {msg.value()}")
            return None
    
    def flush(self):
        """Flush tất cả messages pending"""
        self.producer.flush()
    
    def close(self):
        """Close connections"""
        self.producer.flush()
        self.consumer.close()
        print("[Kafka] Connections closed")