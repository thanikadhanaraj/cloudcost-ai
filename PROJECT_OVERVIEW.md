# CloudCost AI – Intelligent Multi-Project Cloud Resource and Cost Optimization Platform

## Project Name
**CloudCost AI – Intelligent Multi-Project Cloud Resource and Cost Optimization Platform**

## Project Objective
CloudCost AI is a long-term, backend-focused platform designed to help organizations monitor, analyze, and optimize cloud spending and resource utilization across multiple cloud accounts and projects. It ingests standardized billing and utilization data, detects cost and usage anomalies, estimates potential savings, proposes cross-project optimizations through an approval-based workflow, and provides clear, context-aware explanations using Retrieval-Augmented Generation (RAG).

## Target Users
- Startups
- Small companies

## Development Philosophy
- **Backend-First Development:** Prioritize clean domain modeling, reliable data pipelines, strong API contracts, multi-tenant isolation, deterministic analysis, and thorough automated testing before introducing any frontend or external live cloud orchestration.

## Technology Stack
- **Language:** Python
- **Web Framework:** FastAPI
- **Data Validation & Schemas:** Pydantic
- **Database:** PostgreSQL
- **ORM / Data Access:** SQLAlchemy
- **Data Processing & Analysis:** Pandas
- **Testing:** Pytest

## Core Capabilities
1. **Multi-Tenant Company Workspaces:** Isolated company workspaces with clear tenant boundaries for data, configuration, and workflows.
2. **Multiple Cloud Accounts and Projects:** Support for organizing and tracking multiple cloud accounts and projects within a company workspace.
3. **Standardized Billing and Utilization Data Ingestion:** Consistent ingestion pipeline that normalizes billing records and resource utilization metrics into a unified schema.
4. **Cost and Resource Utilization Analysis:** Granular analysis of spend patterns, idle or underutilized resources, and project-level cost attribution.
5. **Cross-Project Resource Optimization:** Identification of optimization opportunities across projects and accounts rather than only in isolated silos.
6. **Anomaly Detection:** Automated detection of unexpected cost spikes and abnormal utilization patterns.
7. **Savings Estimation:** Quantitative estimation of projected cost savings for proposed optimization actions.
8. **Approval-Based Optimization Workflow:** Structured review and human-in-the-loop approval lifecycle before any optimization action is executed.
9. **RAG-Based Explanations:** Retrieval-augmented natural-language explanations that ground recommendations, anomalies, and optimization rationale in relevant domain knowledge and tenant context.

## Scope & Phasing
- **Initial Data Source:** Standardized CSV files
- **Initial Cloud Execution:** Simulated only (no live changes against external cloud environments)
- **Future Cloud Integrations:** AWS, Azure, and Google Cloud
