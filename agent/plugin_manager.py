"""
Plugin Manager - Quản lý dynamic loading và execution của plugins
"""
import importlib
import threading


class PluginManager:
    """
    Quản lý việc load, reload và execute plugins
    """
    
    def __init__(self):
        self.plugins = []
        self.lock = threading.RLock()
    
    def load_plugins(self, plugin_configs=None):
        """
        Load plugins từ config
        """
        with self.lock:
            # Finalize các plugin cũ
            self.finalize_all()
            self.plugins.clear()
            
            # Load plugins mới
            for cls_path in plugin_configs.get('plugins', []):
                try:
                    # Dynamic import
                    plugin_cls = self._resolve_class(cls_path)
                    if plugin_cls:
                        plugin_instance = plugin_cls() # create instance of this plugin
                        plugin_instance.initialize(plugin_configs) # khoi tao plugin
                        self.plugins.append(plugin_instance)
                        print(f"[PluginManager] Loaded: {cls_path}")
                    else:
                        print(f"[PluginManager] Failed to resolve: {cls_path}")
                        
                except Exception as e:
                    print(f"[PluginManager] Error loading {cls_path}: {e}")
    
    def _resolve_class(self, cls_path):
        """
        Import module và lấy class theo path
        """
        try:
            module_name, class_name = cls_path.rsplit(".", 1)
            module = importlib.import_module(module_name)
            return getattr(module, class_name, None)
        except Exception as e:
            print(f"[PluginManager] Resolve error: {e}")
            return None
    
    def process_data(self, data):
        """
        Cho data chạy qua tất cả plugins theo thứ tự
        Nếu plugin nào return None → dừng pipeline, không gửi data đi nữa
        data format: {'timestamp': ..., 'hostname': ..., 'metrics': {...}}
        """
        with self.lock:
            print(f"[PluginManager] Processing data through {len(self.plugins)} plugins")
            for plugin in self.plugins:                
                data = plugin.run(data)
                
                # Plugin return None → skip sending
                if data is None:
                    return None
            
            return data
    
    def finalize_all(self):
        """
        Gọi finalize cho tất cả plugins
        """
        with self.lock:
            for plugin in self.plugins:
                try:
                    plugin.finalize()
                except Exception as e:
                    print(f"[PluginManager] Error finalizing {plugin.name}: {e}")