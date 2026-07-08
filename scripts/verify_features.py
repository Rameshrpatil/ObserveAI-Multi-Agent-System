"""Verify all new modules."""
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

from observeai.core.event_bus_factory import create_event_bus
eb = create_event_bus('asyncio')
print('1. EventBus Factory: OK')

from observeai.core.incident_store import InMemoryIncidentStore, create_incident_store
s = create_incident_store('memory')
print('2. Incident Store: OK')

from observeai.core.dependency_graph import ServiceDependencyGraph
g = ServiceDependencyGraph()
print(f'3. Dep Graph: {len(g.get_all_services())} services, mermaid={len(g.to_mermaid())} chars')
t = g.get_full_topology()
print(f'4. Full Topology: {len(t)} services')

from observeai.ui.dashboard import demo
print('5. Gradio Dashboard: OK')

from observeai.core.llm_adapter import LLMAdapter
a = LLMAdapter(provider="gemini", mock=True)
print(f'6. LLM Adapter: model={a.model}')

from observeai.core.config import settings
print(f'7. Settings: provider={settings.llm_provider}, mock={settings.mock_llm}, bus={settings.event_bus_backend}')

print('ALL 7 NEW FEATURES VERIFIED')
