class BaseAgent:
    def __init__(self, name: str):
        self.name = name
    
    async def process(self, event: dict):
        raise NotImplementedError("Subclasses must implement process method")
