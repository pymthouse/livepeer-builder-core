"""What one paid runner call has signed, and how its failures are told (D54, D58): the manifests it
remembered before asking the signer, the ones the signer confirmed, and whether a failure may have charged."""

from typing import Protocol, runtime_checkable

from livepeer_builder.adapters.call_timer import CallTimer
from livepeer_builder.adapters.signer_failures import refused_by_signer
from livepeer_builder.contracts import AttemptOutcome, PaymentReason
from livepeer_builder.errors import RunnerCallError
from livepeer_builder.protocols import OnSigned


@runtime_checkable
class RemembersManifest(Protocol):
    async def remember(self, manifest_id: str) -> None: ...


@runtime_checkable
class RefusesManifest(Protocol):
    async def refused(self, manifest_id: str) -> None: ...


class PaymentEvents:
    """Sessions of one call. ``unknown`` is ``payment_unknown``: the signer was asked and may have charged."""

    def __init__(self, on_signed: OnSigned | None = None) -> None:
        self.signed = False
        self.unknown = False
        self.manifest_ids: list[str] = []
        self.timer = CallTimer()
        self._on_signed = on_signed

    @property
    def ids(self) -> tuple[str, ...]:
        return tuple(self.manifest_ids)

    async def remember(self, manifest_id: str) -> None:
        """Before the signer is asked: the recorder stores the manifest as ``unknown`` (D54). Its failure
        propagates, and nothing is signed."""
        callback = self._on_signed
        if isinstance(callback, RemembersManifest):
            await callback.remember(manifest_id)

    async def confirmed(self, manifest_id: str) -> None:
        self.signed = True
        self.manifest_ids.append(manifest_id)
        if self._on_signed is not None:
            await self._on_signed(manifest_id)

    async def note_failure(self, manifest_id: str, error: Exception) -> None:
        """A refusal, or a request that never reached the signer (Q3), makes the stored manifest
        ``unpaid``. Anything else leaves it ``unknown``: the signer may have charged."""
        if not refused_by_signer(error):
            self.unknown = True
            return
        callback = self._on_signed
        if isinstance(callback, RefusesManifest):
            await callback.refused(manifest_id)

    def error(
        self,
        kind: AttemptOutcome,
        message: str,
        *,
        status_code: int | None = None,
        body: str | None = None,
        reason: PaymentReason | None = None,
    ) -> RunnerCallError:
        return RunnerCallError(
            kind,
            message,
            payment_sent=self.signed,
            manifest_ids=self.ids,
            status_code=status_code,
            body=body,
            payment_unknown=self.unknown,
            reason=reason,
            timings=self.timer.timings,
        )
