from typing import ClassVar
from uuid import UUID


class DomainError(Exception):
    """Domain failure with a stable public surface and private audit correlation."""

    code: ClassVar[str] = "DOMAIN_ERROR"
    public_message: ClassVar[str] = "The request could not be completed."

    def __init__(self, *, audit_context_id: UUID) -> None:
        super().__init__(self.public_message)
        self.audit_context_id = audit_context_id

    def to_public(self) -> dict[str, str]:
        return {"code": self.code, "message": self.public_message}

    def __repr__(self) -> str:
        return f"{type(self).__name__}(code={self.code!r})"


class AccessDenied(DomainError):
    code = "ACCESS_DENIED"
    public_message = "Access denied."


class ResourceNotFound(DomainError):
    code = "RESOURCE_NOT_FOUND"
    public_message = "Resource not found."


class DuplicateEvent(DomainError):
    code = "DUPLICATE_EVENT"
    public_message = "Event was already processed."


class InvalidTransition(DomainError):
    code = "INVALID_TRANSITION"
    public_message = "State transition is not allowed."


class BudgetExceeded(DomainError):
    code = "BUDGET_EXCEEDED"
    public_message = "Task budget was exhausted."


class SourceUnavailable(DomainError):
    code = "SOURCE_UNAVAILABLE"
    public_message = "Source is unavailable."


class ValidationBlocked(DomainError):
    code = "VALIDATION_BLOCKED"
    public_message = "Validation blocked publication."


class StaleArtifact(DomainError):
    code = "STALE_ARTIFACT"
    public_message = "Artifact is stale."
