import time
from datetime import datetime
import subprocess

network_interface = "eth0"

def get_cpu_usage():
    try:
        cmd = "top -bn1 | grep 'Cpu(s)' | awk '{print 100 - $8}'"
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        return float(result.stdout.strip())
    except:
        return 0.0

def get_memory_usage():
    try:
        cmd = "free | awk '/^Mem:/ { printf(\"%.2f\", $3/$2 * 100) }'"
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        return float(result.stdout.strip())
    except:
        return 0.0

def get_disk_read_usage():
    try:
        cmd = "iostat -d -k 1 2 | awk 'NR>7 {read+=$3} END {print read}'"
        read = float(subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip())
        return read
    except:
        return 0.0
    
def get_disk_write_usage():
    try:
        cmd = "iostat -d -k 1 2 | awk 'NR>7 {write+=$4} END {print write}'"
        write = float(subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip())
        return write
    except:
        return 0.0

def get_netin_usage(network_interface):
    try:
        cmd_in = f"ifstat -i {network_interface} 1 1 | awk 'NR>2 {{print $1}}'"
        net_in = float(subprocess.run(cmd_in, shell=True, capture_output=True, text=True).stdout.strip())
        return net_in
    except:
        return 0.0

def get_netout_usage(network_interface):
    try:
        cmd_out = f"ifstat -i {network_interface} 1 1 | awk 'NR>2 {{print $2}}'"
        net_out = float(subprocess.run(cmd_out, shell=True, capture_output=True, text=True).stdout.strip())
        return net_out
    except:
        return 0.0

def collect_metrics(metrics_to_collect):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    data = {}
    if "cpu" in metrics_to_collect:
        data["cpu"] = get_cpu_usage()
    if "memory" in metrics_to_collect:
        data["ram"] = get_memory_usage()
    if "disk read" in metrics_to_collect:
        data["read"] = get_disk_read_usage()
    if "disk write" in metrics_to_collect:
        data["write"] = get_disk_write_usage()
    if "net in" in metrics_to_collect:
        data["netin"] = get_netin_usage(network_interface)
    if "net out" in metrics_to_collect:
        data["netout"] = get_netout_usage(network_interface)
        
    return now, data
