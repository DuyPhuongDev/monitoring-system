"""
ETCD Client - Quản lý config và heartbeat
Updated để support plugin configuration
"""
import time
import json
import socket
import etcd3
import threading

# ========== CONFIG ==========
ETCD_HOST = 'etcd-0.etcd-service.etcd.svc.cluster.local'
ETCD_PORT = 2379

# Hostname
HOSTNAME = socket.gethostname()

# ETCD keys
HEARTBEAT_KEY = f"/monitor/heartbeat/{HOSTNAME}"
CONF_KEY = f"/monitor/config/{HOSTNAME}"

# Lease TTL
LEASE_TTL = 5

# Thread-safe config
config_lock = threading.RLock()

config_data = {
    "interval": 10,
    "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"],
    "plugins": ["plugins.dedup_plugin.DedupPlugin"]
}

# ETCD connection
etcd = etcd3.client(host=ETCD_HOST, port=ETCD_PORT)


def send_heartbeat():
    """
    Thread: gửi heartbeat định kỳ
    """
    lease = etcd.lease(LEASE_TTL)
    print(f"[Heartbeat] Lease created (TTL={LEASE_TTL}s, ID={lease.id})")
    
    try:
        while True:
            data = json.dumps({
                "status": "alive",
                "timestamp": time.time()
            })
            
            print(f"[Heartbeat] Sending heartbeat at {time.ctime()}")
            etcd.put(HEARTBEAT_KEY, data, lease=lease)
            lease.refresh()
            
            time.sleep(LEASE_TTL / 2)
    
    except KeyboardInterrupt:
        print("[Heartbeat] Stopping...")
        lease.revoke()


def start_config_watcher():
    """
    Thread: watch config key và update khi có thay đổi
    """
    def watcher():
        print(f"[Config] Watching {CONF_KEY}")
        events_iterator, cancel = etcd.watch(CONF_KEY)
        
        for event in events_iterator:
            if event.value:
                try:
                    new_config = json.loads(event.value.decode())
                    
                    # locking để cập nhật config tránh race condition
                    with config_lock:
                        config_data.update(new_config)
                    
                    print(f"[Config] Updated from ETCD:")
                    print(f"  Interval: {new_config.get('interval')}s")
                    print(f"  Metrics: {new_config.get('metrics')}")
                    print(f"  Plugins: {new_config.get('plugins')}")
                
                except json.JSONDecodeError as e:
                    print(f"[Config] JSON decode error: {e}")
    
    t = threading.Thread(target=watcher, daemon=True)
    t.start()
    return t