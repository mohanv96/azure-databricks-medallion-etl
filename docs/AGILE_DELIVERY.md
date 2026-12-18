# Agile Delivery & Collaboration Playbook

## Sprint Ceremonies & Cross-Functional Alignment
- **Sprint Planning**: Break source onboarding & Gold KPI epics with Product Owners and Data Architects into 2-week deliverables sized by source complexity (JDBC vs ADLS file feeds).
- **Daily Stand-ups**: Track Bronze/Silver/Gold task blockers, schema changes from upstream Oracle/app teams, and QA test execution status.
- **Code Reviews**: Enforce modular Python functions (`src/medallion_etl`), parameterized YAML configs, SQL injection-safe Delta `MERGE` builders, and passing `pytest` suites before merge to `main`.
- **Backlog Refinement**: Groom upcoming data quality rules, partition tuning tasks, and Gold mart enhancements with Business Analysts and QA Engineers.
