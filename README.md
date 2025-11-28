### Python Dependencies

- Python 3.9+

---

## Cài đặt

### Bước 1: Cài đặt Dependencies

```bash
# Cài đặt system tools
sudo apt-get update
sudo apt-get install -y sysstat ifstat

# Cài đặt Python packages
pip install -r requirements.txt
```

### Bước 2: Cấu hình

#### Cấu hình etcd và Kafka

Cập nhật các địa chỉ etcd và Kafka trong các file sau:

**Agent** - `agent/etcd_client.py`:

```python
ETCD_HOST = 'etcd-0.etcd-service.etcd.svc.cluster.local'  # Thay bằng địa chỉ etcd của bạn
ETCD_PORT = 2379
```

**gRPC Server** - `grpc_server/grpc_server.py`:

```python
KAFKA_BOOTSTRAP = "kafka-0.kafka-service.kafka.svc.cluster.local:9092"  # Thay bằng địa chỉ Kafka của bạn
```

**Dashboard** - `analysis/analyzer.py`:

```python
ETCD_HOST = "etcd-0.etcd-service.etcd.svc.cluster.local"  # Thay bằng địa chỉ etcd của bạn
ETCD_PORT = 2379
KAFKA_BOOTSTRAP = "kafka-0.kafka-service.kafka.svc.cluster.local:9092"  # Thay bằng địa chỉ Kafka của bạn
```

#### Cấu hình Network Interface (cho Agent)

Sửa file `agent/collect_metrics.py`:

```python
network_interface = "eth0"  # Thay bằng tên interface của bạn (eth0, ens3, v.v.)
```

---

## Chạy hệ thống / Running the System

#### 1. Compile Protocol Buffers

**For Agent:**

```bash
cd agent/
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. monitor.proto
```

**For gRPC Server:**

```bash
cd grpc_server/
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. monitor.proto
```

#### 2. Start gRPC Server

```bash
cd grpc_server/
python grpc_server.py --port 50051
```

#### 3. Start Agent(s)

Chạy trên mỗi node cần giám sát:

```bash
cd agent/
python client.py --host localhost --port 50051
```

**Arguments:**

- `--port`: gRPC server port (default: 50051)
- `--host`: gRPC server host (default: localhost)

#### 4. Start Dashboard

```bash
cd analysis/
python analyzer.py --port 7860 --host 0.0.0.0
```

**Arguments:**

- `--kafka`: Kafka bootstrap servers
- `--port`: Web UI port (default: 7860)
- `--host`: Web UI host (default: 0.0.0.0)

Truy cập dashboard tại: **http://localhost:7860**
