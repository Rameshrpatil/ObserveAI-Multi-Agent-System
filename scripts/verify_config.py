"""Verify all config files parse correctly."""
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

from observeai.core.config import load_config

cfg = load_config('config/observeai.config.yaml')
print("CONFIG YAML: OK")
print(f"  LLM: {cfg['llm']['provider']}/{cfg['llm']['model']}")
print(f"  Ingestion: {cfg['ingestion']['type']}")
print(f"  Safety CB: max {cfg['safety']['circuit_breaker']['max_fixes_per_window']} fixes / {cfg['safety']['circuit_breaker']['window_minutes']} min")
print(f"  Blast radius limit: {cfg['safety']['blast_radius_limit']}")
print(f"  Scaling: triage={cfg['scaling']['triage_workers']}, rca={cfg['scaling']['rca_workers']}, autofix={cfg['scaling']['autofix_workers']}")
print(f"  Webhook port: {cfg['webhook']['port']}")
print(f"  Clusters: {list(cfg['clusters'].keys())}")

import yaml
with open('config/service_ownership.yaml', 'r') as f:
    svc = yaml.safe_load(f)
print(f"\nSERVICE OWNERSHIP YAML: OK")
print(f"  Services: {list(svc['service_ownership'].keys())}")
print("\nALL CONFIGS VALID")
