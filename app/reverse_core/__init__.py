"""Reverse Core: domain-neutral reverse-engineering contracts and services.

Spec: docs/superpowers/specs/2026-08-09-reverse-engineering-skill-factory-design.md.
This package must not import GTM, Feishu, OpenAI, SQLAlchemy, Celery, or any
concrete parser; persistence and external systems live in adapter layers.
"""
