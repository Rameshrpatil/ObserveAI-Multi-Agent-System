"""Seed the ChromaDB RAG knowledge base with historical incidents."""
import sys
import os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

from observeai.adapters.rag import ChromaKnowledgeBase

def seed():
    rag = ChromaKnowledgeBase()
    
    incidents = [
        ("hist-001", "payment-service OOMKilled due to memory leak in connection pool", "RESTART_POD resolved immediately. Root cause: unbounded connection pool growth under high traffic."),
        ("hist-002", "auth-service JWT validation failures after secret rotation", "Restarted auth-service pods to pick up new secrets from Kubernetes Secret store."),
        ("hist-003", "database-service connection timeout due to max_connections exceeded", "SCALE_REPLICAS from 2 to 5 resolved the connection pressure."),
        ("hist-004", "api-gateway 503 errors caused by upstream user-service crash loop", "Fixed by restarting user-service which was stuck in CrashLoopBackOff."),
        ("hist-005", "data-ingestion-service Kafka consumer lag exceeding 10,000 messages", "SCALE_REPLICAS from 1 to 3 resolved the consumer lag."),
    ]
    
    for incident_id, summary, resolution in incidents:
        rag.add_incident(incident_id, summary, resolution)
    
    print(f"✅ Seeded {len(incidents)} historical incidents into ChromaDB RAG.")

if __name__ == "__main__":
    seed()
