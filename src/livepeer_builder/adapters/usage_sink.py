"""The CloudEvents HTTP sink of job events (``LPB_USAGE_EVENTS_URL``; docs/contracts/engine.md#job-events).

``UsageEventSink`` over HTTP: one POST per batch, ``application/cloudevents-batch+json``, with
``LPB_USAGE_EVENTS_TOKEN`` as a bearer when it is set. OpenMeter's ingest route takes this as it is; so
does any receiver of the CloudEvents HTTP binding's batched mode. A field with no value (``None``, such
as a USD fee the provider did not price) is left out of the event rather than sent as ``null``, which
OpenMeter's ingest refuses ("Value is not nullable").

- A 2xx is taken: every event of the batch.
- No answer, a timeout, 408, 429 or a 5xx is ``ProviderUnavailable``: the batch is sent again later.
- Any other status is ``ProviderError`` with it: the sink refused the batch, and the publisher finds out
  which events it refused.

No redirect is followed, so the token goes to the configured address only. **No error carries the
token**: the error is built where the request is in hand and returned, then raised by ``raised``
(``adapters/clean_errors.py``), so it chains nothing of httpx's, which holds the request and its headers.
"""

from collections.abc import Sequence

import httpx

from livepeer_builder.adapters.clean_errors import raised
from livepeer_builder.contracts import UsageEvent
from livepeer_builder.errors import ProviderError, ProviderUnavailable

BATCH_CONTENT_TYPE = "application/cloudevents-batch+json"
_RETRYABLE = frozenset({408, 429})


class CloudEventsSink:
    """``UsageEventSink`` that POSTs each batch to one address. The caller closes it (``aclose``)."""

    def __init__(
        self,
        url: str,
        token: str | None,
        *,
        timeout_s: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,  # tests: a mock transport
    ) -> None:
        self._url = url
        self._headers = {"content-type": BATCH_CONTENT_TYPE, "accept": "application/json"}
        if token:
            self._headers["authorization"] = f"Bearer {token}"
        self._client = httpx.AsyncClient(timeout=timeout_s, follow_redirects=False, transport=transport)

    async def send(self, events: Sequence[UsageEvent]) -> None:
        if events:
            raised(await self._post(events))

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _post(self, events: Sequence[UsageEvent]) -> Exception | None:
        body = "[" + ",".join(event.model_dump_json(exclude_none=True) for event in events) + "]"
        try:
            response = await self._client.post(self._url, content=body.encode(), headers=self._headers)
        except httpx.HTTPError as error:  # not chained: it holds the request, with the token
            return ProviderUnavailable(f"the usage event sink gave no answer ({type(error).__name__})")
        status = response.status_code
        if 200 <= status < 300:
            return None
        if status in _RETRYABLE or status >= 500:
            return ProviderUnavailable(f"the usage event sink is not taking events now (HTTP {status})")
        return ProviderError(status, "the usage event sink refused the batch")
