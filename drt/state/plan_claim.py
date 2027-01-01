"""Single-use plan claims as an additive state capability (#1245)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Protocol, runtime_checkable

from drt.state._objectstore import ObjectClient, ObjectPreconditionError


class PlanClaimError(RuntimeError):
    """A shared plan claim could not be read or written safely."""


class PlanClaimAlreadyExists(PlanClaimError):
    """A different apply already created the claim."""


@runtime_checkable
class PlanClaimStore(Protocol):
    """Optional atomic store for the single-use ``drt apply`` claim.

    This is deliberately separate from the frozen ``StateStore`` protocol.
    Backends that do not implement it retain the local claim-file behavior.
    """

    def read(self, plan_id: str) -> dict[str, Any] | None: ...

    def create(self, claim: dict[str, Any]) -> None: ...

    def finish(self, plan_id: str, state: str) -> None: ...

    def location(self, plan_id: str) -> str: ...


class ObjectStorePlanClaimStore:
    """Plan claims backed by one conditional object per plan."""

    def __init__(self, client: ObjectClient, *, prefix: str | None = None) -> None:
        self._client = client
        self._prefix = prefix.strip("/") if prefix else ""

    def _key(self, plan_id: str) -> str:
        relative = f"applied_plans/{plan_id}.json"
        return f"{self._prefix}/{relative}" if self._prefix else relative

    def location(self, plan_id: str) -> str:
        return self._key(plan_id)

    @staticmethod
    def _decode(body: bytes | None, key: str) -> dict[str, Any] | None:
        if body is None:
            return None
        try:
            value = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
            raise PlanClaimError(f"shared plan claim '{key}' is not valid JSON") from exc
        if not isinstance(value, dict):
            raise PlanClaimError(f"shared plan claim '{key}' is not a JSON object")
        return value

    @staticmethod
    def _encode(claim: dict[str, Any]) -> bytes:
        try:
            return json.dumps(claim, allow_nan=False).encode("utf-8")
        except (TypeError, ValueError, RecursionError) as exc:
            raise PlanClaimError("shared plan claim is not JSON-serializable") from exc

    def read(self, plan_id: str) -> dict[str, Any] | None:
        key = self._key(plan_id)
        body, _ = self._client.read_for_update(key)
        return self._decode(body, key)

    def create(self, claim: dict[str, Any]) -> None:
        plan_id = claim.get("plan_id")
        if not isinstance(plan_id, str) or not plan_id:
            raise PlanClaimError("shared plan claim has no plan_id")
        key = self._key(plan_id)
        current, token = self._client.read_for_update(key)
        if current is not None:
            raise PlanClaimAlreadyExists(f"shared plan claim '{key}' already exists")
        try:
            encoded = self._encode(claim)
            self._client.write_if(key, encoded, token)
        except ObjectPreconditionError as exc:
            raise PlanClaimAlreadyExists(f"shared plan claim '{key}' already exists") from exc

        # Some S3-compatible endpoints accept If-None-Match but ignore it. A
        # single successful create would therefore look safe while a second
        # runner could overwrite the claim. Reuse the original create-only
        # token and require the backend to reject the probe before allowing an
        # apply to proceed.
        try:
            self._client.write_if(key, encoded, token)
        except ObjectPreconditionError:
            return
        except Exception as exc:
            raise PlanClaimError(
                f"shared plan claim '{key}' conditional-create conformance could not "
                "be verified; refusing to apply"
            ) from exc
        raise PlanClaimError(
            f"shared plan claim '{key}' store accepted a second conditional create; "
            "refusing to apply"
        )

    def finish(self, plan_id: str, state: str) -> None:
        key = self._key(plan_id)
        body, token = self._client.read_for_update(key)
        claim = self._decode(body, key)
        if claim is None:
            raise PlanClaimError(f"shared plan claim '{key}' disappeared before finalization")
        claim.update(state=state, finished_at=datetime.now(timezone.utc).isoformat())
        try:
            self._client.write_if(key, self._encode(claim), token)
        except ObjectPreconditionError as exc:
            raise PlanClaimError(f"shared plan claim '{key}' changed before finalization") from exc
