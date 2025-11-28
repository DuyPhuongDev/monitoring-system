from base import BasePlugin

class WriteLogPlugin(BasePlugin):
    """
    Plugin write log dữ liệu metrics vào file để theo dõi.
    """
    
    def initialize(self, config=None):
        print(f"[{self.name}] Initialized WriteLogPlugin")
    
    def run(self, data):
        """
        Write log metrics data to a file.
        """
        metrics = data.get("metrics", {})
        timestamp = data.get("timestamp", "unknown_time")
        hostname = data.get("hostname", "unknown_host")

        log_line = f"{timestamp} - {hostname} - {metrics}\n"
        
        with open("metrics_log.txt", "a") as log_file:
            log_file.write(log_line)
        
        print(f"[{self.name}] Logged metrics: {log_line.strip()}")
        return data
        
    
    def finalize(self):
        print(f"[{self.name}] Finalized")