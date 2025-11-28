### Python Dependencies

- Python 3.9+
- See `requirements.txt` for full list

---

## 🚀 Cài đặt / Installation

### Bước 1: Cài đặt Dependencies / Step 1: Install Dependencies

#### On Ubuntu/Debian:

```bash
# Cài đặt system tools
sudo apt-get update
sudo apt-get install -y sysstat ifstat

# Cài đặt Python packages
pip install -r requirements.txt
```

### Bước 2: Cấu hình

#### Cấu hình etcd và Kafka / Configure etcd and Kafka

Cập nhật các địa chỉ etcd và Kafka trong các file sau:

**For Agent** - `agent/etcd_client.py`:

```python
ETCD_HOST = 'etcd-0.etcd-service.etcd.svc.cluster.local'  # Thay bằng địa chỉ etcd của bạn
ETCD_PORT = 2379
```

**For gRPC Server** - `grpc_server/grpc_server.py`:

```python
KAFKA_BOOTSTRAP = "kafka-0.kafka-service.kafka.svc.cluster.local:9092"  # Thay bằng địa chỉ Kafka của bạn
```

**For Dashboard** - `analysis/analyzer.py`:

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

## 🏃 Chạy hệ thống / Running the System

### Phương án 1: Chạy Local (Development) / Option 1: Local Development

#### 1️⃣ Compile Protocol Buffers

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

#### 2️⃣ Start gRPC Server

```bash
cd grpc_server/
python grpc_server.py --port 50051
```

#### 3️⃣ Start Agent(s)

Chạy trên mỗi node cần giám sát:

```bash
cd agent/
python client.py --host localhost --port 50051
```

#### 4️⃣ Start Dashboard

```bash
cd analysis/
python analyzer.py --port 7860 --host 0.0.0.0
```

**Arguments:**

- `--kafka`: Kafka bootstrap servers
- `--port`: Web UI port (default: 7860)
- `--host`: Web UI host (default: 0.0.0.0)

Truy cập dashboard tại: **http://localhost:7860**
