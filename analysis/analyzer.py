import gradio as gr
import json
import time
import uuid
import threading
from collections import defaultdict, deque
from datetime import datetime
from confluent_kafka import Consumer, Producer, KafkaError
import plotly.graph_objects as go
import etcd3


# ========== ETCD CONFIG ==========
ETCD_HOST = "etcd-0.etcd-service.etcd.svc.cluster.local"
ETCD_PORT = 2379
NODE_HEARTBEAT_PREFIX = "/monitor/heartbeat/"
NODE_CONF_PREFIX = "/monitor/config/"

# ========== KAFKA CONFIG ==========
KAFKA_BOOTSTRAP = "kafka-0.kafka-service.kafka.svc.cluster.local:9092,kafka-1.kafka-service.kafka.svc.cluster.local:9092,kafka-2.kafka-service.kafka.svc.cluster.local:9092"
METRICS_TOPIC = "monitoring-metrics"
COMMANDS_TOPIC = "monitoring-commands"
COMMAND_RESULTS_TOPIC = "monitoring-command-results"

# ========== GLOBAL STATE ==========
class DashboardState:
    def __init__(self):
        # Node status từ metrics
        self.nodes = {}  # {hostname: {'alive': bool, 'last_seen': timestamp, 'metrics': {...}}}
        self.nodes_lock = threading.RLock()
        
        # Metrics history cho charts (lưu 100 điểm gần nhất)
        self.metrics_history = defaultdict(lambda: defaultdict(lambda: deque(maxlen=100)))
        # Structure: {hostname: {metric_name: deque([{time, value}])}}
        
        # Command results log
        self.command_results = deque(maxlen=100)  # Lưu 100 results gần nhất
        self.command_lock = threading.RLock()
        
        # Node configs (default config)
        self.node_configs = {}  # {hostname: config_dict}
        self.config_lock = threading.RLock()
        
        # Kafka clients
        self.consumer = None  # Consumer cho metrics
        self.command_results_consumer = None  # Consumer cho command results
        self.producer = None
        self.running = False
        
        # etcd client
        self.etcd_client = None

state = DashboardState()


# ========== KAFKA SETUP ==========
def setup_kafka(bootstrap_servers=KAFKA_BOOTSTRAP):
    """Setup Kafka consumer và producer"""
    try:
        # Consumer cho metrics
        state.consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': 'dashboard-metrics-group',
            'auto.offset.reset': 'latest'
        })
        state.consumer.subscribe([METRICS_TOPIC])
        
        # Consumer cho command results
        state.command_results_consumer = Consumer({
            'bootstrap.servers': bootstrap_servers,
            'group.id': 'dashboard-command-results-group',
            'auto.offset.reset': 'latest'
        })
        state.command_results_consumer.subscribe([COMMAND_RESULTS_TOPIC])
        
        # Producer cho commands
        state.producer = Producer({
            'bootstrap.servers': bootstrap_servers
        })
        
        print(f"[Dashboard] Kafka connected: {bootstrap_servers}")
        return True
    except Exception as e:
        print(f"[Dashboard] Kafka connection failed: {e}")
        return False

# ========== KAFKA CONSUMER THREAD ==========
def kafka_consumer_thread():
    """Background thread để consume metrics từ Kafka"""
    print("[Dashboard] Consumer thread started")
    
    while state.running:
        try:
            msg = state.consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[Consumer] Error: {msg.error()}")
                continue
            
            # Parse metric
            data = json.loads(msg.value().decode('utf-8'))
            hostname = data['hostname']
            metric = data['metric']
            value = data['value']
            timestamp = data['time']
            
            # Update node status
            with state.nodes_lock:
                if hostname not in state.nodes:
                    state.nodes[hostname] = {
                        'alive': True,
                        'last_seen': time.time(),
                        'metrics': {}
                    }
                
                node = state.nodes[hostname]
                node['alive'] = True
                node['last_seen'] = time.time()
                node['metrics'][metric] = value
            
            # Update metrics history
            state.metrics_history[hostname][metric].append({
                'time': timestamp,
                'value': value
            })
        
        except json.JSONDecodeError:
            continue
        except Exception as e:
            print(f"[Consumer] Error: {e}")
            time.sleep(1)
    
    print("[Dashboard] Consumer thread stopped")


def command_results_consumer_thread():
    """Background thread để consume command results từ Kafka"""
    print("[Dashboard] Command results consumer thread started")
    
    while state.running:
        try:
            msg = state.command_results_consumer.poll(timeout=1.0)
            
            if msg is None:
                continue
            
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[CommandResultsConsumer] Error: {msg.error()}")
                continue
            
            # Parse command result
            data = json.loads(msg.value().decode('utf-8'))
            
            # Lưu vào command results log
            with state.command_lock:
                state.command_results.append({
                    'time': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    'type': 'RESULT',
                    'hostname': data.get('hostname', 'unknown'),
                    'command': data.get('command', 'unknown'),
                    'command_id': data.get('command_id', 'unknown'),
                    'output': data.get('output', data.get('result', 'No output'))
                })
            
            print(f"[CommandResultsConsumer] Received result for command_id: {data.get('command_id')}")
        
        except json.JSONDecodeError:
            continue
        except Exception as e:
            print(f"[CommandResultsConsumer] Error: {e}")
            time.sleep(1)
    
    print("[Dashboard] Command results consumer thread stopped")


def check_node_alive_thread():
    """Thread để check nodes timeout (>15s không có metrics = dead)"""
    print("[Dashboard] Alive checker thread started")
    
    while state.running:
        current_time = time.time()
        
        with state.nodes_lock:
            for hostname, node in state.nodes.items():
                if current_time - node['last_seen'] > 15:
                    node['alive'] = False
        
        time.sleep(5)
    
    print("[Dashboard] Alive checker thread stopped")


# ========== ETCD SETUP ==========
def setup_etcd(etcd_host=None, etcd_port=None):
    """Setup etcd client"""
    try:
        # Sử dụng constants nếu không có argument
        host = etcd_host if etcd_host else ETCD_HOST
        port = etcd_port if etcd_port else ETCD_PORT
        
        state.etcd_client = etcd3.client(host=host, port=port)
        # Test connection
        state.etcd_client.status()
        print(f"[Dashboard] etcd connected: {host}:{port}")
        return True
    except Exception as e:
        print(f"[Dashboard] etcd connection failed: {e}")
        return False


# ========== ETCD HEARTBEAT WATCH ==========
def watch_heartbeat_thread():
    """Background thread để watch heartbeat từ etcd và update node status"""
    print("[Dashboard] Heartbeat watch thread started")
    
    if not state.etcd_client:
        print("[Dashboard] etcd client not available, heartbeat watch disabled")
        return
    
    while state.running:
        try:
            # Watch tất cả keys với prefix NODE_HEARTBEAT_PREFIX
            watch_iterator, cancel = state.etcd_client.watch_prefix(NODE_HEARTBEAT_PREFIX)
            
            for event in watch_iterator:
                if not state.running:
                    cancel()
                    break
                
                try:
                    # Extract hostname từ key: /monitor/heartbeat/{hostname}
                    key = event.key.decode('utf-8') if isinstance(event.key, bytes) else event.key
                    
                    if not key.startswith(NODE_HEARTBEAT_PREFIX):
                        continue
                    
                    hostname = key.replace(NODE_HEARTBEAT_PREFIX, '').strip('/')
                    
                    if not hostname:
                        continue
                    
                    current_time = time.time()
                    
                    # Update node status
                    with state.nodes_lock:
                        if hostname not in state.nodes:
                            state.nodes[hostname] = {
                                'alive': True,
                                'last_seen': current_time,
                                'last_heartbeat': current_time,
                                'metrics': {}
                            }
                        
                        node = state.nodes[hostname]
                        
                        # Nếu có value trong event, parse timestamp từ heartbeat
                        if event.value:
                            try:
                                heartbeat_data = json.loads(event.value.decode('utf-8'))
                                # Có thể có timestamp trong heartbeat data
                                if 'timestamp' in heartbeat_data:
                                    node['last_heartbeat'] = heartbeat_data['timestamp']
                                else:
                                    node['last_heartbeat'] = current_time
                            except:
                                node['last_heartbeat'] = current_time
                        else:
                            node['last_heartbeat'] = current_time
                        
                        node['alive'] = True
                        node['last_seen'] = current_time
                        
                        print(f"[Heartbeat] Node {hostname} is alive (heartbeat updated)")
                
                except Exception as e:
                    print(f"[Heartbeat] Error processing event: {e}")
                    continue
        
        except Exception as e:
            print(f"[Heartbeat] Watch error: {e}")
            time.sleep(2)  # Retry after 2 seconds
    
    print("[Dashboard] Heartbeat watch thread stopped")


def check_node_alive_from_heartbeat():
    """Check node alive/dead dựa trên heartbeat timeout từ etcd"""
    if not state.etcd_client:
        return
    
    current_time = time.time()
    heartbeat_timeout = 15  # 15 giây không có heartbeat = dead
    
    with state.nodes_lock:
        # Lấy tất cả heartbeat keys từ etcd
        try:
            all_keys = state.etcd_client.get_prefix(NODE_HEARTBEAT_PREFIX)
            
            # Tạo set các hostnames có heartbeat trong etcd
            etcd_alive_nodes = set()
            for value, metadata in all_keys:
                if metadata:
                    key = metadata.key.decode('utf-8') if isinstance(metadata.key, bytes) else metadata.key
                    hostname = key.replace(NODE_HEARTBEAT_PREFIX, '').strip('/')
                    if hostname:
                        etcd_alive_nodes.add(hostname)
                        
                        # Parse timestamp từ heartbeat value nếu có
                        heartbeat_timestamp = current_time
                        if value:
                            try:
                                heartbeat_data = json.loads(value.decode('utf-8'))
                                if 'timestamp' in heartbeat_data:
                                    heartbeat_timestamp = heartbeat_data['timestamp']
                            except:
                                pass
                        
                        # Update node nếu có trong state
                        if hostname in state.nodes:
                            state.nodes[hostname]['alive'] = True
                            state.nodes[hostname]['last_heartbeat'] = heartbeat_timestamp
                            state.nodes[hostname]['last_seen'] = current_time
                        else:
                            # Thêm node mới nếu chưa có
                            state.nodes[hostname] = {
                                'alive': True,
                                'last_seen': current_time,
                                'last_heartbeat': heartbeat_timestamp,
                                'metrics': {}
                            }
            
            # Check timeout cho các nodes đã biết
            for hostname, node in state.nodes.items():
                if hostname not in etcd_alive_nodes:
                    # Node không có trong etcd heartbeat = dead
                    node['alive'] = False
                elif 'last_heartbeat' in node:
                    # Check timeout
                    if current_time - node['last_heartbeat'] > heartbeat_timeout:
                        node['alive'] = False
        
        except Exception as e:
            print(f"[Heartbeat] Error checking heartbeat: {e}")


def check_node_alive_thread():
    """Thread để check nodes timeout dựa trên heartbeat từ etcd"""
    print("[Dashboard] Alive checker thread started (using etcd heartbeat)")
    
    while state.running:
        check_node_alive_from_heartbeat()
        time.sleep(5)  # Check mỗi 5 giây
    
    print("[Dashboard] Alive checker thread stopped")


# ========== KAFKA PRODUCER (SEND COMMANDS) ==========
def send_command_to_kafka(hostname, command):
    """Gửi command tới Kafka với cấu trúc: {command, hostname, command_id}"""
    try:
        command_id = str(uuid.uuid4())
        cmd_data = {
            'command': command,
            'hostname': hostname,
            'command_id': command_id
        }
        
        msg = json.dumps(cmd_data)
        state.producer.produce(
            COMMANDS_TOPIC,
            value=msg.encode('utf-8'),
            key=hostname.encode('utf-8')
        )
        state.producer.poll(0)
        
        # Log command sent
        with state.command_lock:
            state.command_results.append({
                'time': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                'type': 'SENT',
                'hostname': hostname,
                'command': command,
                'command_id': command_id,
                'output': f"Command sent: {command}"
            })
        
        return f"✅ Command sent to {hostname}: {command} (ID: {command_id})"
    
    except Exception as e:
        return f"❌ Error: {str(e)}"


# ========== UI FUNCTIONS ==========
# Section 1: Nodes display (hình tròn màu xanh)
def get_alive_nodes_display():
    """Hiển thị các nodes alive dạng hình tròn màu xanh"""
    with state.nodes_lock:
        alive_nodes = [hostname for hostname, node in state.nodes.items() if node['alive']]
        
        if not alive_nodes:
            return "<div style='text-align: center; padding: 20px; color: #95a5a6;'>⏳ Chưa có nodes alive nào</div>"
        
        html = "<div style='display: flex; flex-wrap: wrap; gap: 20px; justify-content: center; padding: 20px;'>"
        
        for hostname in sorted(alive_nodes):
            node = state.nodes[hostname]
            last_seen = time.time() - node['last_seen']
            
            html += f"""
            <div style="text-align: center;">
                <div style="
                    width: 80px; 
                    height: 80px; 
                    border-radius: 50%; 
                    background: linear-gradient(135deg, #27ae60, #2ecc71);
                    display: flex; 
                    align-items: center; 
                    justify-content: center;
                    color: white;
                    font-weight: bold;
                    font-size: 14px;
                    box-shadow: 0 4px 6px rgba(0,0,0,0.1);
                    cursor: pointer;
                    transition: transform 0.2s;
                " onmouseover="this.style.transform='scale(1.1)'" onmouseout="this.style.transform='scale(1)'">
                    🟢
                </div>
                <div style="margin-top: 10px; font-size: 12px; color: #2c3e50; font-weight: bold;">
                    {hostname}
                </div>
                <div style="font-size: 10px; color: #7f8c8d;">
                    {last_seen:.1f}s ago
                </div>
            </div>
            """
        
        html += "</div>"
        return html


# Section 2: Node metrics (auto-update)
def get_selected_node_metrics(hostname):
    """Lấy metrics của node được chọn"""
    if not hostname:
        return "⚠️ Vui lòng chọn một node", gr.update(choices=[], value=None)
    
    with state.nodes_lock:
        if hostname not in state.nodes:
            return f"❌ Node '{hostname}' không tồn tại", gr.update(choices=[], value=None)
        
        node = state.nodes[hostname]
        status_icon = "🟢" if node['alive'] else "🔴"
        status_text = "ALIVE" if node['alive'] else "DEAD"
        last_seen = time.time() - node['last_seen']
        
        # Tạo HTML hiển thị metrics
        html = f"""
        <div style="font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; padding: 15px;">
            <h3 style="color: {'#27ae60' if node['alive'] else '#e74c3c'}; margin-top: 0;">
                {status_icon} {hostname} - {status_text}
            </h3>
            <p style="color: #7f8c8d; font-size: 12px;">Last seen: {last_seen:.1f}s ago</p>
            <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 15px; margin-top: 15px;">
        """
        
        metrics = node['metrics']
        if metrics:
            for metric_name, value in sorted(metrics.items()):
                if isinstance(value, (int, float)):
                    display_value = f"{value:.2f}" if isinstance(value, float) else str(value)
                else:
                    display_value = str(value)
                
                html += f"""
                <div style="background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); 
                            padding: 15px; 
                            border-radius: 8px; 
                            color: white;
                            box-shadow: 0 2px 4px rgba(0,0,0,0.1);">
                    <div style="font-size: 11px; opacity: 0.9; margin-bottom: 5px;">{metric_name}</div>
                    <div style="font-size: 24px; font-weight: bold;">{display_value}</div>
                </div>
                """
        else:
            html += "<p style='color: #95a5a6;'>Chưa có metrics nào</p>"
        
        html += """
            </div>
        </div>
        """
        
        # Update metrics dropdown
        metrics_list = list(metrics.keys()) if metrics else []
        return html, gr.update(choices=metrics_list, value=metrics_list[0] if metrics_list else None)


def get_all_metrics_display():
    """Lấy tất cả metrics real-time để hiển thị"""
    with state.nodes_lock:
        if not state.nodes:
            return "⏳ Đang chờ dữ liệu từ Kafka...", "📊 Chưa có nodes nào được phát hiện"
        
        # Tạo HTML table để hiển thị metrics
        html_content = """
        <div style="font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; padding: 10px;">
        """
        
        alive_count = 0
        dead_count = 0
        
        for hostname, node in sorted(state.nodes.items()):
            status_icon = "🟢" if node['alive'] else "🔴"
            status_text = "ALIVE" if node['alive'] else "DEAD"
            last_seen = time.time() - node['last_seen']
            
            if node['alive']:
                alive_count += 1
            else:
                dead_count += 1
            
            html_content += f"""
            <div style="border: 2px solid {'#27ae60' if node['alive'] else '#e74c3c'}; 
                        border-radius: 10px; 
                        padding: 15px; 
                        margin-bottom: 20px; 
                        background: {'#ecf0f1' if node['alive'] else '#fadbd8'};">
                <h3 style="margin-top: 0; color: {'#27ae60' if node['alive'] else '#e74c3c'};">
                    {status_icon} {hostname} - {status_text}
                </h3>
                <p style="color: #7f8c8d; font-size: 12px;">Last seen: {last_seen:.1f}s ago</p>
                <div style="display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 10px; margin-top: 10px;">
            """
            
            metrics = node['metrics']
            if metrics:
                for metric_name, value in sorted(metrics.items()):
                    # Format value based on type
                    if isinstance(value, (int, float)):
                        display_value = f"{value:.2f}" if isinstance(value, float) else str(value)
                    else:
                        display_value = str(value)
                    
                    html_content += f"""
                    <div style="background: white; padding: 10px; border-radius: 5px; border-left: 4px solid #3498db;">
                        <strong style="color: #34495e; font-size: 12px;">{metric_name}</strong>
                        <div style="color: #2c3e50; font-size: 18px; font-weight: bold; margin-top: 5px;">
                            {display_value}
                        </div>
                    </div>
                    """
            else:
                html_content += "<p style='color: #95a5a6;'>No metrics available</p>"
            
            html_content += """
                </div>
            </div>
            """
        
        html_content += "</div>"
        
        # Summary text với timestamp
        current_time = datetime.now().strftime("%H:%M:%S")
        summary_text = f"🟢 Alive: {alive_count} | 🔴 Dead: {dead_count} | 📈 Total Nodes: {len(state.nodes)} | 🕐 Last Update: {current_time}"
        
        return html_content, summary_text


def get_node_list():
    """Lấy danh sách nodes cho dropdown"""
    with state.nodes_lock:
        nodes = list(state.nodes.keys())
        return gr.update(choices=nodes, value=nodes[0] if nodes else None)


def get_node_details(hostname):
    """Lấy thông tin chi tiết của 1 node"""
    if not hostname:
        return "Select a node to view details"
    
    with state.nodes_lock:
        if hostname not in state.nodes:
            return f"Node '{hostname}' not found"
        
        node = state.nodes[hostname]
        
        status_icon = "🟢" if node['alive'] else "🔴"
        status_text = "ALIVE" if node['alive'] else "DEAD"
        last_seen = time.time() - node['last_seen']
        
        details = f"## {status_icon} Node: {hostname}\n\n"
        details += f"**Status:** {status_text}\n\n"
        details += f"**Last Seen:** {last_seen:.1f}s ago\n\n"
        details += f"### Current Metrics:\n\n"
        
        metrics = node['metrics']
        if metrics:
            for metric, value in metrics.items():
                details += f"- **{metric}:** {value:.2f}\n"
        else:
            details += "*No metrics available*\n"
        
        return details


def create_metric_chart(hostname, metric_name):
    """Tạo chart cho 1 metric của 1 node"""
    if not hostname or not metric_name:
        return go.Figure()
    
    history = state.metrics_history.get(hostname, {}).get(metric_name, deque())
    
    if not history:
        fig = go.Figure()
        fig.add_annotation(
            text=f"No data for {metric_name}",
            xref="paper", yref="paper",
            x=0.5, y=0.5, showarrow=False,
            font=dict(size=20)
        )
        return fig
    
    # Extract data
    times = [point['time'] for point in history]
    values = [point['value'] for point in history]
    
    # Create chart
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=times,
        y=values,
        mode='lines+markers',
        name=metric_name,
        line=dict(width=2),
        marker=dict(size=4)
    ))
    
    fig.update_layout(
        title=f"{hostname} - {metric_name}",
        xaxis_title="Time",
        yaxis_title="Value",
        hovermode='x unified',
        template='plotly_white',
        height=400
    )
    
    return fig


def get_available_metrics(hostname):
    """Lấy danh sách metrics available cho node"""
    if not hostname:
        return gr.update(choices=[], value=None)
    
    with state.nodes_lock:
        if hostname not in state.nodes:
            return gr.update(choices=[], value=None)
        
        metrics = list(state.nodes[hostname]['metrics'].keys())
        return gr.update(choices=metrics, value=metrics[0] if metrics else None)


def get_command_logs():
    """Lấy logs của commands"""
    with state.command_lock:
        if not state.command_results:
            return "No command results yet"
        
        logs = "## 📝 Command Results\n\n"
        
        # Reverse để mới nhất ở trên
        for result in reversed(list(state.command_results)):
            log_type = result['type']
            icon = "📤" if log_type == "SENT" else "📥"
            
            logs += f"**{icon} [{result['time']}] {result['hostname']}**\n"
            logs += f"```\n{result['output']}\n```\n\n"
            logs += "---\n\n"
        
        return logs


def execute_command(hostname, command):
    """Execute command trên node"""
    if not hostname:
        return "❌ Please select a hostname"
    
    if not command:
        return "❌ Please enter a command"
    
    result = send_command_to_kafka(hostname, command)
    return result


# Section 4: Config management (sử dụng etcd)
def send_config_to_etcd(hostname, config_json):
    """Gửi config update tới etcd"""
    if not hostname:
        return "❌ Vui lòng chọn hostname"
    
    if not state.etcd_client:
        return "❌ etcd client chưa được kết nối"
    
    try:
        # Parse và validate config
        config_data = json.loads(config_json)
        
        # Validate config structure
        if not isinstance(config_data, dict):
            return "❌ Config phải là JSON object"
        
        # Put config vào etcd với key: NODE_CONF_PREFIX/{hostname}
        etcd_key = f"{NODE_CONF_PREFIX}{hostname}"
        config_value = json.dumps(config_data)
        
        state.etcd_client.put(etcd_key, config_value)
        
        # Lưu config vào state
        with state.config_lock:
            state.node_configs[hostname] = config_data
        
        print(f"[Config] Updated config for {hostname} in etcd: {etcd_key}")
        return f"✅ Config đã được cập nhật vào etcd cho {hostname}"
    
    except json.JSONDecodeError as e:
        return f"❌ Lỗi JSON: {str(e)}"
    except Exception as e:
        return f"❌ Lỗi: {str(e)}"


def get_node_config(hostname):
    """Lấy config của node từ etcd (hoặc default config)"""
    default_config = {
        "interval": 10,
        "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"],
        "plugins": ["plugins.dedup_plugin.DedupPlugin"]
    }
    
    if not hostname:
        return json.dumps(default_config, indent=2)
    
    # Thử lấy từ etcd trước
    if state.etcd_client:
        try:
            etcd_key = f"{NODE_CONF_PREFIX}{hostname}"
            value, _ = state.etcd_client.get(etcd_key)
            
            if value:
                config_data = json.loads(value.decode('utf-8'))
                # Lưu vào state
                with state.config_lock:
                    state.node_configs[hostname] = config_data
                return json.dumps(config_data, indent=2)
        except Exception as e:
            print(f"[Config] Error reading from etcd: {e}")
    
    # Nếu không có trong etcd, thử lấy từ state
    with state.config_lock:
        if hostname in state.node_configs:
            return json.dumps(state.node_configs[hostname], indent=2)
    
    # Trả về default config
    return json.dumps(default_config, indent=2)


# ========== GRADIO UI ==========
def create_dashboard():
    """Tạo Gradio interface với 4 sections"""
    
    with gr.Blocks(title="Real-time Monitoring Dashboard", theme=gr.themes.Soft()) as dashboard:
        gr.Markdown("# Real-time Monitoring Dashboard")
        
        # ========== SECTION 1: ALIVE NODES (Hình tròn màu xanh) ==========
        gr.Markdown("## 🔵 Section 1: Alive Nodes")
        nodes_display = gr.HTML("⏳ Đang chờ dữ liệu...")
        
        # ========== SECTION 2: NODE METRICS (Auto-update) ==========
        gr.Markdown("## 📈 Section 2: Node Metrics")
        
        with gr.Row():
            node_selector = gr.Dropdown(
                label="Chọn Node",
                choices=[],
                interactive=True,
                scale=2
            )
            refresh_nodes_btn = gr.Button("🔄 Refresh Nodes", scale=1)
        
        node_metrics_display = gr.HTML("⚠️ Vui lòng chọn một node")
        metric_chart_dropdown = gr.Dropdown(
            label="Chọn Metric để vẽ biểu đồ",
            choices=[],
            interactive=True
        )
        metric_chart = gr.Plot(label="Metric Chart")
        
        # ========== SECTION 3: COMMAND EXECUTION ==========
        gr.Markdown("## ⚡ Section 3: Execute Commands")
        
        with gr.Row():
            cmd_hostname = gr.Dropdown(
                label="Target Hostname",
                choices=[],
                interactive=True,
                scale=2
            )
            refresh_cmd_nodes = gr.Button("🔄", scale=1)
        
        with gr.Row():
            cmd_command = gr.Textbox(
                label="Command",
                placeholder="e.g., ls, mkdir, echo, ps, df, free",
                scale=2
            )
        
        exec_btn = gr.Button("▶️ Execute Command", variant="primary", size="lg")
        cmd_result = gr.Textbox(label="Command Result", lines=3)
        
        # Command results log
        gr.Markdown("### 📋 Command Results Log")
        command_logs = gr.Markdown("Chưa có command results")
        
        # ========== SECTION 4: CONFIG MANAGEMENT ==========
        gr.Markdown("## ⚙️ Section 4: Node Configuration")
        
        with gr.Row():
            config_hostname = gr.Dropdown(
                label="Chọn Node để cấu hình",
                choices=[],
                interactive=True,
                scale=2
            )
            refresh_config_nodes = gr.Button("🔄", scale=1)
            load_config_btn = gr.Button("📥 Load Config", scale=1)
        
        config_editor = gr.Code(
            label="Config JSON",
            language="json",
            value=json.dumps({
                "interval": 10,
                "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"],
                "plugins": ["plugins.dedup_plugin.DedupPlugin"]
            }, indent=2),
            lines=10
        )
        
        send_config_btn = gr.Button("💾 Gửi Config", variant="primary", size="lg")
        config_result = gr.Textbox(label="Config Result", lines=2)
        
        # ========== EVENT HANDLERS ==========
        
        # Section 1: Auto-update nodes display
        def update_nodes_display():
            return get_alive_nodes_display()
        
        dashboard.load(
            fn=update_nodes_display,
            outputs=nodes_display,
            every=2  # Update mỗi 2 giây
        )
        
        # Section 2: Update node list và metrics
        def update_node_list(current_value=None):
            """Update node list nhưng giữ nguyên selection hiện tại nếu có thể"""
            with state.nodes_lock:
                nodes = list(state.nodes.keys())
                
                # Nếu có current_value và nó vẫn còn trong danh sách, giữ nguyên
                if current_value and current_value in nodes:
                    return gr.update(choices=nodes, value=current_value)
                
                # Nếu không có current_value hoặc current_value không còn trong danh sách
                return gr.update(choices=nodes, value=nodes[0] if nodes else None)
        
        refresh_nodes_btn.click(
            fn=update_node_list,
            inputs=node_selector,  # Pass current value
            outputs=node_selector
        )
        
        def update_node_metrics(hostname):
            html, dropdown_update = get_selected_node_metrics(hostname)
            return html, dropdown_update
        
        node_selector.change(
            fn=update_node_metrics,
            inputs=node_selector,
            outputs=[node_metrics_display, metric_chart_dropdown]
        )
        
        # Auto-update metrics khi có data mới (không cần reload page)
        # Sử dụng một function wrapper để lấy node từ selector
        def auto_update_metrics(selected_node):
            if selected_node:
                html, _ = get_selected_node_metrics(selected_node)
                return html
            return "⚠️ Vui lòng chọn một node"
        
        # Auto-update metrics với node được chọn
        dashboard.load(
            fn=auto_update_metrics,
            inputs=node_selector,
            outputs=node_metrics_display,
            every=1  # Update mỗi 1 giây - không cần reload page
        )
        
        # Auto-update node list (giữ nguyên selection hiện tại)
        dashboard.load(
            fn=update_node_list,
            inputs=node_selector,  # Pass current value để giữ nguyên selection
            outputs=node_selector,
            every=5
        )
        
        # Metric chart
        def update_chart(hostname, metric):
            if hostname and metric:
                return create_metric_chart(hostname, metric)
            return go.Figure()
        
        metric_chart_dropdown.change(
            fn=update_chart,
            inputs=[node_selector, metric_chart_dropdown],
            outputs=metric_chart
        )
        
        # Auto-update chart
        dashboard.load(
            fn=update_chart,
            inputs=[node_selector, metric_chart_dropdown],
            outputs=metric_chart,
            every=2
        )
        
        # Section 3: Command execution
        refresh_cmd_nodes.click(
            fn=update_node_list,
            inputs=cmd_hostname,  # Pass current value
            outputs=cmd_hostname
        )
        
        dashboard.load(
            fn=update_node_list,
            inputs=cmd_hostname,  # Pass current value để giữ nguyên selection
            outputs=cmd_hostname,
            every=5
        )
        
        exec_btn.click(
            fn=execute_command,
            inputs=[cmd_hostname, cmd_command],
            outputs=cmd_result
        )
                
        # Auto-update command logs
        dashboard.load(
            fn=get_command_logs,
            outputs=command_logs,
            every=2
        )
        
        # Section 4: Config management
        refresh_config_nodes.click(
            fn=update_node_list,
            inputs=config_hostname,  # Pass current value
            outputs=config_hostname
        )
        
        dashboard.load(
            fn=update_node_list,
            inputs=config_hostname,  # Pass current value để giữ nguyên selection
            outputs=config_hostname,
            every=5
        )
            
        load_config_btn.click(
            fn=get_node_config,
            inputs=config_hostname,
            outputs=config_editor
        )
        
        send_config_btn.click(
            fn=send_config_to_etcd,
            inputs=[config_hostname, config_editor],
            outputs=config_result
                )
        
        gr.Markdown("---")
        gr.Markdown("💡 **Lưu ý:** Dashboard tự động cập nhật real-time. Section 2 sẽ tự động làm mới khi có data mới từ Kafka.")
    
    return dashboard


# ========== MAIN ==========
def main():
    import argparse
    
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--kafka",
        default="kafka-0.kafka-service.kafka.svc.cluster.local:9092,"
                "kafka-1.kafka-service.kafka.svc.cluster.local:9092"
                ",kafka-2.kafka-service.kafka.svc.cluster.local:9092",
        help="Kafka bootstrap servers"
    )
    parser.add_argument("--port", type=int, default=7860, help="Web UI port")
    parser.add_argument("--host", default="0.0.0.0", help="Web UI host")
    args = parser.parse_args()
    
    print("="*60)
    print("🚀 Starting Monitoring Dashboard")
    print("="*60)
    
    # Setup Kafka
    if not setup_kafka(args.kafka):
        print("❌ Failed to connect to Kafka. Exiting...")
        return
    
    # Setup etcd
    etcd_connected = setup_etcd(ETCD_HOST, ETCD_PORT)
    if not etcd_connected:
        print("⚠️  Warning: Failed to connect to etcd. Config management and heartbeat watch will not work.")
    
    # Start background threads
    state.running = True
    
    consumer_thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    consumer_thread.start()
    
    command_results_thread = threading.Thread(target=command_results_consumer_thread, daemon=True)
    command_results_thread.start()
    
    # Start heartbeat watch thread nếu etcd connected
    if etcd_connected:
        heartbeat_thread = threading.Thread(target=watch_heartbeat_thread, daemon=True)
        heartbeat_thread.start()
        print("✅ Heartbeat watch thread started")
    
    alive_thread = threading.Thread(target=check_node_alive_thread, daemon=True)
    alive_thread.start()
    
    print(f"✅ Background threads started")
    print(f"🌐 Starting web UI on http://{args.host}:{args.port}")
    print("="*60)
    
    # Create and launch dashboard
    dashboard = create_dashboard()
    
    try:
        dashboard.launch(
            server_name=args.host,
            server_port=args.port,
            share=False,
            show_error=True,
        )
    except KeyboardInterrupt:
        print("\n🛑 Shutting down...")
        state.running = False
        
        if state.consumer:
            state.consumer.close()
        
        if state.command_results_consumer:
            state.command_results_consumer.close()
        
        if state.producer:
            state.producer.flush()
        
        print("✅ Shutdown complete")


if __name__ == "__main__":
    main()