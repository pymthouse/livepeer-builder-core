"""The token-billing adapter package (D94): one external package's reference implementation of
``livepeer_builder.protocols.TokenBillingPort``, and nothing of the engine's depends on it.

Every module here may be lifted into its own distribution unchanged: an editor or consumer that wants
token billing depends on ``livepeer-builder`` directly, implements or reuses this port implementation,
and hands it to the transport it builds (``SdkRunnerTransport(..., token_billing=...)``) or supplies as
its own transport through ``EngineSupply.transport``. Nothing in ``runtime/``, ``services/`` or ``http/``
imports this package; the engine asks a transport's port through the protocol only.

- ``job``: what one token-priced call may sign — its input estimate and bound, its output cap and chunk,
  the counts of each payment. No network.
- ``reply``: the request and reply format — the body the runner is sent, the stream relay, and one
  completion assembled from the chunks.
- ``funding``: the signer posts (a body the SDK cannot send), the orchestrator's meter, and the top-up
  loop that funds one payment session in output chunks.
- ``port``: ``TokenPaymentBilling``, the ``TokenBillingPort`` the transport is given.
"""
