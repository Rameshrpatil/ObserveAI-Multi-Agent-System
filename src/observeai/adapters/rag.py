import logging
import chromadb
from chromadb.config import Settings

logger = logging.getLogger(__name__)

class ChromaKnowledgeBase:
    def __init__(self, persist_directory: str = "./chroma_db"):
        self.client = chromadb.PersistentClient(path=persist_directory)
        self.collection = self.client.get_or_create_collection(name="incidents")
        
    def add_incident(self, incident_id: str, summary: str, resolution: str):
        """Store a resolved incident for future reference."""
        document = f"Summary: {summary} | Resolution: {resolution}"
        self.collection.add(
            documents=[document],
            metadatas=[{"incident_id": incident_id}],
            ids=[incident_id]
        )
        logger.info(f"Added incident {incident_id} to Chroma RAG knowledge base.")

    def query_similar_incidents(self, error_signature: str, n_results: int = 1) -> list:
        """Find historical incidents matching the current error."""
        logger.info(f"Querying Chroma RAG for similar error: {error_signature}")
        results = self.collection.query(
            query_texts=[error_signature],
            n_results=n_results
        )
        if results['documents'] and results['documents'][0]:
            return results['documents'][0]
        return []
