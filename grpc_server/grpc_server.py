"""
Central gRPC Server
"""
import time
import uuid
import threading
import argparse
import json
from concurrent import futures
from collections import defaultdict
from queue import Queue

import grpc
import monitor_pb2
import monitor_pb2_grpc

from kafka_client import KafkaClient

# ========== KAFKA CONFIG ==========
KAFKA_BOOTSTRAP = "kafka-0.kafka-service.kafka.svc.cluster.local:9092,kafka-1.kafka-service.kafka.svc.cluster.local:9092,kafka-2.kafka-service.kafka.svc.cluster.local:9092"
METRICS_TOPIC = "monitoring-metrics"
COMMANDS_TOPIC = "monitoring-commands"
COMMAND_RESULTS_TOPIC = "monitoring-command-results"


# Client streams để gửi commands
client_streams = {}  # {hostname: context}
pending_commands = {}   # hostname -> Queue()
streams_lock = threading.RLock()

# Kafka client
kafka_client = None

# ========== gRPC SERVICE ==========
class MonitoringService(monitor_pb2_grpc.MonitoringServiceServicer):
    
    def CommandStream(self, request_iterator, context):
        """
        Bi-directional stream với agents
        """
        hostname = None
        
        try:
            for response in request_iterator:
                hostname = response.hostname
                
                # Register stream
                with streams_lock:
                    if hostname not in client_streams:
                        client_streams[hostname] = context
                        print(f"[gRPC] Agent connected: {hostname}")
                
                # Handle METRICS
                if response.type == "metrics" and response.metrics:
                    print(f"[gRPC] Metrics from {hostname}:")
                    for metric in response.metrics:
                        print(f"  - {metric.metric}: {metric.value} at {metric.time}")
                    
                    # Forward to Kafka
                    kafka_client.send_metrics(hostname, response.metrics)
                    print(f"[gRPC] Metrics from {hostname} → Kafka")
                
                # Handle COMMAND RESULT
                elif response.type == "command_result":
                    print(f"[gRPC] Command result from {hostname}:")
                    print(f"  ID: {response.command_id}")
                    print(f"  Exit: {response.exit_code}")
                    print(f"  Output: {response.output}")
                    
                    # Forward to Kafka
                    kafka_client.send_command_result(response)
                    print(f"[gRPC] Command result from {hostname} → Kafka")
                    
                q = pending_commands.get(hostname)
                if q and not q.empty():
                    cmd = q.get()   # cmd là CommandRequest (protobuf)

                    yield cmd
                    print(f"[gRPC] Sent command → {hostname}: {cmd.command}")
                    
        except grpc.RpcError as e:
            print(f"[gRPC] Stream error from {hostname}: {e}")
        finally:
            # Unregister stream
            if hostname:
                with streams_lock:
                    client_streams.pop(hostname, None)
                print(f"[gRPC] Agent disconnected: {hostname}")

def kafka_command_poller():
    """
    Thread: poll commands từ Kafka và forward tới agents
    """
    while True:
        try:
            cmd_data = kafka_client.poll_commands(timeout=1.0)
            
            if cmd_data:
                target_host = cmd_data.get('hostname', 'all')
                command = cmd_data.get('command', 'echo "dummy command"')
                cmd_id = cmd_data.get('command_id', str(uuid.uuid4()))
                
                print(f"[Kafka] Command received: {command} → {target_host}")
                
                # Tạo protobuf command
                cmd_req = monitor_pb2.CommandRequest(
                    command_id=cmd_id,
                    command=command
                )
                
                # Gửi tới agent(s)
                with streams_lock:
                    if target_host == 'all':
                        targets = list(client_streams.keys())
                    else:
                        targets = [target_host] if target_host in client_streams else []
                    
                    for host in targets:
                        try:
                            if host not in pending_commands:
                                pending_commands[host] = Queue()
                                
                            pending_commands[host].put(cmd_req)
                            print(f"[gRPC] Queued command for {host}: {command}")
                        except Exception as e:
                            print(f"[gRPC] Failed to send to {host}: {e}")
        
        except Exception as e:
            print(f"[Kafka Poller] Error: {e}")
        
        time.sleep(0.5)

# ========== MAIN ==========
def serve(port):
    """
    Start gRPC server
    """
    global kafka_client
    
    # Connect to Kafka
    kafka_client = KafkaClient(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        metrics_topic=METRICS_TOPIC,
        commands_topic=COMMANDS_TOPIC,
        commands_results_topic=COMMAND_RESULTS_TOPIC
    )
    
    # Start gRPC server
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    monitor_pb2_grpc.add_MonitoringServiceServicer_to_server(
        MonitoringService(), server
    )
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"[gRPC] Server listening on port {port}")
    
    # Start background threads
    threading.Thread(target=kafka_command_poller, daemon=True).start()
    
    print("[Server] All systems online")
    
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("\n[Server] Shutting down...")
        kafka_client.close()
        server.stop(0)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=50051)
    args = parser.parse_args()
    
    serve(args.port)