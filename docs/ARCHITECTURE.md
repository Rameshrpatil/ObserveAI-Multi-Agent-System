# ObserveAI — Architecture Documentation

## System Overview

ObserveAI is a multi-agent AI system designed to autonomously observe, diagnose, and remediate failures in distributed microservices architectures at enterprise scale.

## Layered Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    INGESTION LAYER                          │
│  OpenTelemetry Collector │ Webhook API │ File Tail │ Mock   │
├─────────────────────────────────────────────────────────────┤
│                    PROCESSING LAYER                         │
│  Event Bus (AsyncIO/Redis/Kafka) → Dedup Engine → Triage    │
├─────────────────────────────────────────────────────────────┤
│                    STATE & KNOWLEDGE LAYER                  │
│  PostgreSQL Incident Store │ ChromaDB RAG │ Dep Graph       │
├─────────────────────────────────────────────────────────────┤
│                    INTELLIGENCE LAYER                       │
│  Orchestrator │ RCA Agent │ LLM Adapter (Gemini/Claude)     │
├─────────────────────────────────────────────────────────────┤
│                    ACTION LAYER                             │
│  Auto-Fix Agent │ Circuit Breaker │ Multi-Cluster K8s       │
├─────────────────────────────────────────────────────────────┤
│                    COMPLIANCE & UI LAYER                    │
│  PII Scrubber │ Audit Trail │ Prometheus │ Gradio Dashboard │
└─────────────────────────────────────────────────────────────┘
```

## Event Flow

1. Logs/Traces enter via OTLP, Webhook, or File Tail adapters
2. Event Bus routes logs to the Triage Agent
3. Dedup Engine filters duplicate error signatures
4. PII Scrubber masks sensitive data before LLM exposure
5. LLM Adapter sends sanitized data to Gemini/Claude/OpenAI
6. Orchestrator records state to PostgreSQL Incident Store and routes to RCA Agent
7. RCA Agent enriches with 24h historical logs + dynamic trace dependency graph + RAG
8. Orchestrator evaluates auto_fixable flag
9. If fixable: Auto-Fix Agent checks circuit breaker + blast radius → executes K8s action
10. If not fixable: Notification Agent escalates to humans via Slack
11. Every step is recorded in the immutable Audit Trail
12. Operators monitor everything via the Gradio Real-Time Dashboard

## Data Models

### TriageReport
- `incident_id`, `severity`, `type`, `affected_services`
- `error_signature`, `sample_logs`, `frequency`, `confidence`

### RCAReport
- `incident_id`, `root_cause_service`, `root_cause_type`, `root_cause_summary`
- `failure_chain`, `contributing_factors`, `confidence`
- `auto_fixable`, `suggested_fix_type`, `escalate`

## Security Model

- All data paths pass through the PII Scrubber before reaching external LLMs
- Circuit Breaker prevents runaway automated fixes
- Blast Radius Checker prevents high-impact fixes without human approval
- Bearer token authentication on Webhook API endpoints
- Kubernetes RBAC limits ObserveAI's infrastructure permissions
- Immutable audit trail for SOC2/HIPAA/ISO 27001 compliance
