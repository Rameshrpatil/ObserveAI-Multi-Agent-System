import abc


class BaseAgent(abc.ABC):
    def __init__(self, name: str):
        self.name = name
    
    @abc.abstractmethod
    async def process(self, event: dict):
        """Subclasses must implement this method to handle incoming events."""
        ...
