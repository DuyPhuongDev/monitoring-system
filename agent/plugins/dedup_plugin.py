"""
Deduplication Plugin - Chặn gửi data trùng lặp để tiết kiệm bandwidth
"""
from base import BasePlugin


class DedupPlugin(BasePlugin):
    """
    Plugin ngăn chặn việc gửi data giống hệt lần trước để tiết kiệm băng thông.
    """
    
    def initialize(self, config=None):
        """
        last_metrics format: {'memory_usage': 45.0, 'cpu_load': 12.5, ...}
        """
        self.last_metrics = {}
        print(f"[{self.name}] Initialized DedupPlugin")
    
    def run(self, data):
        """
        Chỉ gửi nếu metrics thay đổi so với lần trước.
        """
        current_metrics = data.get("metrics", {})

        # Lần đầu luôn gửi
        if not self.last_metrics:
            self.last_metrics = current_metrics.copy()
            print(f"[{self.name}] First metrics → sending")
            return data

        # So sánh thay đổi
        if current_metrics != self.last_metrics:
            print(f"[{self.name}] Metrics changed → sending")
            self.last_metrics = current_metrics.copy()
            return data

        # Không thay đổi → skip
        print(f"[{self.name}] No change → skip")
        return None
        
    
    def finalize(self):
        print(f"[{self.name}] Finalized")
        self.last_metrics.clear()