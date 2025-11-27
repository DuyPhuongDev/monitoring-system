from abc import ABC, abstractmethod

class BasePlugin(ABC):
    
    def __init__(self):
        self.name = self.__class__.__name__
        self.enable = True
    
    @abstractmethod
    def initialize(self, config=None):
        pass
    
    @abstractmethod
    def run(self, data):
        pass
    
    @abstractmethod
    def finalize(self):
        pass