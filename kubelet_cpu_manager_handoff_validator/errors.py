"""Typed failures used by the handoff state machine."""

from __future__ import annotations

from typing import Any, Dict


class HandoffError(Exception):
    code = "HANDOFF_ERROR"

    def __init__(self, message: str = "", *, code: str | None = None,
                 details: Dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message or self.__class__.__name__
        self.code = code or self.__class__.code
        self.details = details or {}

    def to_dict(self) -> Dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


class FenceViolation(HandoffError):
    code = "MANAGER_EPOCH_FENCED"


class CapacityExceeded(HandoffError):
    code = "MEMORY_CAPACITY_EXCEEDED"


class ConflictError(HandoffError):
    code = "OWNERSHIP_CONFLICT"


class TopologyError(HandoffError):
    code = "TOPOLOGY_INVALID"


class InsufficientCpuCapacity(HandoffError):
    code = "INSUFFICIENT_EXCLUSIVE_CPU"


class TransactionAborted(HandoffError):
    code = "TRANSACTION_ABORTED"


class ReconciliationError(HandoffError):
    code = "RECONCILIATION_FAILED"
