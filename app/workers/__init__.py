"""Agent Workers — domain-specialized analysis producing structured evidence.

Workers never import model vendors, connector implementations, ORM models, or
report templates.  They produce Observation / MetricRequest / ProposedClaim /
EvidenceGap / Contradiction records; ingestion into the Evidence Ledger is
handled by the orchestrator.
"""
