"""JWT bearer, the second half: from a verified token's claims to an ``ActorContext`` (#49, D45).

``adapters/jwt.py`` verifies a token; this module reads what its claims say: the actor, the tenant, the
permissions its scopes grant, the credential kind, and the attributes a job keeps
(``LPB_JWT_ATTRIBUTE_CLAIMS``). Nothing here verifies anything, and it imports no JWT library.
"""

from dataclasses import dataclass
from typing import Any

from livepeer_builder.contracts import ActorContext, AuthProvenance, Operation
from livepeer_builder.errors import NotAuthenticated

# What a token's scopes may grant. Admin is a credential kind (LPB_JWT_ADMIN_SCOPE), never a scope string,
# and actors.assert belongs to the trusted-backend credential alone (D14).
GRANTABLE = frozenset(
    {Operation.DISCOVER, Operation.JOBS_RUN, Operation.JOBS_READ, Operation.COSTS_READ, Operation.EVENTS_READ}
)


@dataclass(frozen=True)
class JwtSettings:
    issuer: str
    audience: tuple[str, ...]
    mcp_resource: str | None = None
    algorithms: tuple[str, ...] = ("RS256", "ES256")
    actor_claim: str = "sub"
    tenant_claim: str | None = None  # exactly one of these (#163 review): the claim naming the tenant,
    tenant_id: str | None = None  # or the one tenant of every token, at most 200 characters like a claim
    scope_claim: str = "scope"
    scope_prefix: str = ""
    admin_scope: str | None = None  # None: no token is an admin credential
    admin_read_scope: str | None = None  # an auditor, a read-only admin (D46); admin_scope wins
    leeway_s: float = 30.0
    realm: str = "livepeer-builder"
    token_types: tuple[str, ...] = ("at+jwt", "application/at+jwt")  # lower case; "jwt" is the opt-out
    max_lifetime_s: float = 3600.0  # exp - iat
    name_claim: str | None = "preferred_username"  # the display name for the operator's actor list (D48)
    # attribute name -> claim: what a job keeps of the token (LPB_JWT_ATTRIBUTE_CLAIMS), never an identity
    attribute_claims: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if self.mcp_resource is not None and self.mcp_resource in self.audience:
            raise ValueError("mcp_resource is one of the REST audiences: REST would take MCP's tokens")
        if (self.tenant_claim is None) == (self.tenant_id is None):  # neither has a default
            raise ValueError("set exactly one of tenant_claim and tenant_id: where each token's tenant is")
        if self.tenant_id is not None and len(self.tenant_id) > 200:  # every record stores 200 (schema.ID)
            raise ValueError("the JWT tenant id is longer than 200 characters")

    def tenant(self, claims: dict[str, Any]) -> str:
        """The token's tenant: its claim's value, or the one tenant every token is in."""
        if self.tenant_claim is not None:
            return _identity(claims, self.tenant_claim)
        assert self.tenant_id is not None  # __post_init__: exactly one is set
        return self.tenant_id

    @property
    def strict(self) -> bool:
        """RFC 9068 only: a plain JWT is refused, and client_id and jti are required."""
        return "jwt" not in self.token_types


def actor_from_claims(settings: JwtSettings, claims: dict[str, Any]) -> ActorContext:
    """The actor a verified token's claims name (docs/contracts/access.md#jwt-bearer)."""
    actor_id = _identity(claims, settings.actor_claim)
    tenant_id = settings.tenant(claims)
    scopes = _scopes(claims.get(settings.scope_claim))
    named = {
        scope.removeprefix(settings.scope_prefix)
        for scope in scopes
        if scope.startswith(settings.scope_prefix)
    }
    admin = settings.admin_scope is not None and settings.admin_scope in scopes
    auditor = settings.admin_read_scope is not None and settings.admin_read_scope in scopes
    jti = claims.get("jti")
    name = claims.get(settings.name_claim) if settings.name_claim else None
    return ActorContext(
        actor_id=actor_id,
        tenant_id=tenant_id,
        permissions=frozenset(operation.value for operation in GRANTABLE if operation.value in named),
        credential_kind="clearinghouse_admin" if admin else "auditor" if auditor else "actor",
        auth=AuthProvenance(
            method="jwt", issuer=settings.issuer, credential_id=jti if isinstance(jti, str) else None
        ),
        display_name=name[:200] if isinstance(name, str) and name else None,
        attributes=_attributes(claims, settings.attribute_claims),
    )


def _text(claims: dict[str, Any], name: str) -> str:
    value = claims.get(name)
    if not isinstance(value, str) or not value:
        raise NotAuthenticated(f"the token has no {name} claim")
    return value


def _identity(claims: dict[str, Any], name: str) -> str:
    """An actor or tenant id, which every record stores in 200 characters (``store.schema.ID``).
    A longer one is refused here, not cut: cutting could merge two people (John, #53 review)."""
    value = _text(claims, name)
    if len(value) > 200:
        raise NotAuthenticated(f"the token's {name} claim is longer than 200 characters")
    return value


def _attributes(claims: dict[str, Any], wanted: tuple[tuple[str, str], ...]) -> dict[str, str]:
    """The attributes a job keeps: each claim of ``wanted`` that the token carries as text a record can
    store (``StoredText``: at most 200 characters, no NUL, valid Unicode). Any other is left out, never
    cut: an attribute is a label for the job's events, and a cut value could name someone else."""
    kept: dict[str, str] = {}
    for name, claim in wanted:
        value = claims.get(claim)
        if isinstance(value, str) and _storable(value):
            kept[name] = value
    return kept


def _storable(value: str) -> bool:
    if not 0 < len(value) <= 200 or "\x00" in value:
        return False
    try:
        value.encode("utf-8")  # a lone surrogate (JSON's "\ud800") is no text PostgreSQL stores
    except UnicodeEncodeError:
        return False
    return True


def _scopes(value: object) -> set[str]:
    """RFC 9068's space-separated ``scope``, or a list such as Entra's ``scp``."""
    if isinstance(value, str):
        return set(value.split())
    if isinstance(value, list):
        return {item for item in value if isinstance(item, str)}
    return set()
