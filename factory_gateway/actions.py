"""The gateway's own check of an action's fields. It trusts nothing the board sends, nor what
a factory run asks for (`requested`, homelab#4470).

The board checked the item when a session wrote it, and checked the verb when the operator
asked for the run. The gateway checks again, against its own copy of the rules, before it
makes any call: the board is reachable from claude.ai, the gateway holds a cluster write
credential, and a check here is what keeps the one from steering the other.

Admission (homelab#3712, `gateway-guard`) enforces the same limits on the cluster side, and
more: which fields a patch may change, and that a Job comes from a CronJob. The namespace
list below mirrors that policy's so that a refusal is clear and costs no API call; the
policy is the guard, not this list.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    TypeAdapter,
    ValidationError,
)

_DNS_LABEL = r"[a-z0-9]([-a-z0-9]*[a-z0-9])?"
Label = Annotated[str, StringConstraints(max_length=63, pattern=rf"^{_DNS_LABEL}$")]
Subdomain = Annotated[
    str, StringConstraints(max_length=253, pattern=rf"^{_DNS_LABEL}(\.{_DNS_LABEL})*$")
]

# The longest target a run may name, in characters: a web capability's, and any other's.
MAX_WEB_TARGET = 2000
MAX_TARGET = 200


def _web_url(url: str) -> str:
    """An absolute http or https URL with a host and no user. Whether its address is public is
    not checked here. The messages never hold the URL."""
    # URL parsers differ on these: some drop them, and some read a backslash as a slash.
    if any(c == "\\" or c.isspace() or not c.isprintable() for c in url):
        raise ValueError("must be one URL, with no space, backslash or control character")
    try:
        parts = urlsplit(url)
        host = parts.hostname
        _ = parts.port  # Read for its check: a bad port raises.
    except ValueError:
        raise ValueError("must be a URL with a readable host and port") from None
    if parts.scheme not in ("http", "https"):
        raise ValueError("must be an absolute http or https URL")
    if "@" in parts.netloc:
        raise ValueError("must hold no user or password")
    if not host:
        raise ValueError("must have a host")
    return url


WebUrl = Annotated[str, StringConstraints(max_length=MAX_WEB_TARGET), AfterValidator(_web_url)]
Query = Annotated[str, StringConstraints(min_length=1, max_length=MAX_WEB_TARGET)]

# What the operator's `run` may do. A run's capabilities are more: those from `scale-to-zero` on
# have no item verb.
VERBS = ("rollout restart", "create job", "annotate")

# What a run may ask of the web (homelab#4556). web.py fetches. Nothing searches yet: a search has
# a check and a policy row, and no tool.
WEB_FETCH, WEB_SEARCH = "web-fetch", "web-search"
WEB_CAPABILITIES = (WEB_FETCH, WEB_SEARCH)

# What a run may read about a database (homelab#4710): sizes, counts and the like, and no row of it.
# database.py reads. A grant is for one database, whichever of the readings a call then asks for.
DATABASE_METADATA = "database-metadata"
# The databases' names, as the settings may list them and a request may name one.
DATABASE_NAME = r"[a-z_][a-z0-9_-]{0,62}"
Database = Annotated[str, StringConstraints(pattern=rf"^{DATABASE_NAME}$")]

# What a run may ask for (homelab#4470), by the name the policy table and the board use: the
# verb, and the arguments its target names, in order, with a "/" between them. A refresh may
# end in "/hard". No Kubernetes name holds a "/". A web capability's target is its one argument,
# whole, which may hold one, and `database-metadata`'s is the database.
CAPABILITIES = {
    "rollout-restart": ("rollout restart", ("namespace", "resource", "name")),
    "create-job": ("create job", ("namespace", "cronjob", "job")),
    "annotate": ("annotate", ("namespace", "application")),
    "scale-to-zero": ("scale to zero", ("namespace", "resource", "name")),
    "suspend-cronjob": ("suspend cronjob", ("namespace", "cronjob")),
    "pause-sync": ("pause sync", ("namespace", "application")),
    DATABASE_METADATA: ("database metadata", ("database",)),
    WEB_FETCH: ("web fetch", ("url",)),
    WEB_SEARCH: ("web search", ("query",)),
}

# homelab#3712: no request of the gateway's is admitted in these. `argocd` is among them
# but for an Application's refresh annotation and sync policy, all the gateway changes there.
PROTECTED_NAMESPACES = frozenset(
    {
        "argocd",
        "cnpg-system",
        "factory-board",
        "factory-gateway",
        "kube-system",
        "monitoring",
        "pocket-id",
        "postgres",
        "sealed-secrets",
        "velero",
    }
)
ARGOCD_NAMESPACE = "argocd"


class Refused(Exception):
    """The fields fail the gateway's check: nothing is called."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class _Action(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class RolloutRestart(_Action):
    verb: Literal["rollout restart"]
    namespace: Label
    resource: Literal["deployment", "statefulset", "daemonset"]
    name: Subdomain

    @property
    def target(self) -> str:
        return f"{self.resource}/{self.name}"


class CreateJob(_Action):
    verb: Literal["create job"]
    namespace: Label
    cronjob: Subdomain
    # A Job's name is also its pods' `job-name` label value, so a label, not a subdomain.
    job: Label

    @property
    def target(self) -> str:
        return f"cronjob/{self.cronjob} job/{self.job}"


class Annotate(_Action):
    """An Argo CD refresh: the one annotation, on an Application."""

    verb: Literal["annotate"]
    namespace: Label
    application: Subdomain
    hard: bool = False

    @property
    def target(self) -> str:
        return f"application/{self.application}"


class ScaleToZero(_Action):
    verb: Literal["scale to zero"]
    namespace: Label
    # A DaemonSet has no replica count.
    resource: Literal["deployment", "statefulset"]
    name: Subdomain


class SuspendCronJob(_Action):
    verb: Literal["suspend cronjob"]
    namespace: Label
    cronjob: Subdomain


class PauseSync(_Action):
    """Argo CD's automated sync of one Application, taken off."""

    verb: Literal["pause sync"]
    namespace: Label
    application: Subdomain


class WebFetch(_Action):
    verb: Literal["web fetch"]
    url: WebUrl


class WebSearch(_Action):
    verb: Literal["web search"]
    query: Query


class DatabaseMetadata(_Action):
    """Whether the gateway reads this database's metadata is a setting's to say (database.py)."""

    verb: Literal["database metadata"]
    database: Database


Action = RolloutRestart | CreateJob | Annotate
# What replaces a value that the gateway puts back later (homelab#4545). For a run only.
Change = ScaleToZero | SuspendCronJob | PauseSync
# What an action tool does on the cluster.
OnCluster = Action | Change
Web = WebFetch | WebSearch
# What calls nothing on the cluster, so that no namespace is protected from it.
OffCluster = Web | DatabaseMetadata
Requested = OnCluster | OffCluster
_ACTION: TypeAdapter[Action] = TypeAdapter(
    Annotated[RolloutRestart | CreateJob | Annotate, Field(discriminator="verb")]
)
_ON_CLUSTER: TypeAdapter[OnCluster] = TypeAdapter(
    Annotated[
        RolloutRestart | CreateJob | Annotate | ScaleToZero | SuspendCronJob | PauseSync,
        Field(discriminator="verb"),
    ]
)
_WEB: TypeAdapter[Web] = TypeAdapter(Annotated[WebFetch | WebSearch, Field(discriminator="verb")])
_DATABASE: TypeAdapter[DatabaseMetadata] = TypeAdapter(DatabaseMetadata)


def parse(fields: Any) -> Action:
    """The action a run's fields ask for, or Refused with the reason."""
    if not isinstance(fields, dict):
        raise Refused("the item's fields are not an object")
    item: dict[str, Any] = fields  # pyright: ignore[reportUnknownVariableType]
    if item.get("kind") != "kubectl":
        raise Refused("the gateway runs kubectl items only")
    if item.get("break_glass") is not False:
        raise Refused("a break-glass item runs on the workstation, never here")
    raw = item.get("action")
    if not isinstance(raw, dict):
        raise Refused("the item has no action")
    action: dict[str, Any] = raw  # pyright: ignore[reportUnknownVariableType]
    verb = action.get("verb")
    if verb not in VERBS:
        shown = verb if isinstance(verb, str) and len(verb) <= 40 else "this verb"
        raise Refused(
            f"the gateway does not run {shown!r}: only rollout restart, create job and annotate"
        )
    return _checked(_ACTION, action)


def longest_target(capability: str) -> int:
    """How many characters a request's target may have. One the gateway does not have is
    bounded as a cluster capability is."""
    return MAX_WEB_TARGET if capability in WEB_CAPABILITIES else MAX_TARGET


def requested(capability: str, target: str) -> Requested:
    """The action a run asks for by a capability and a target, or Refused with the reason.
    For the cluster, the same check as an item's action, the protected namespaces included. For a
    database, that the gateway reads it is still to be checked (`Databases.check`)."""
    if capability not in CAPABILITIES:
        *most, last = CAPABILITIES
        raise Refused(
            f"the gateway has no capability {capability!r}: only {', '.join(most)} and {last}"
        )
    verb, names = CAPABILITIES[capability]
    if capability in WEB_CAPABILITIES:
        return _checked(_WEB, {"verb": verb, names[0]: target})
    if capability == DATABASE_METADATA:
        return _checked(_DATABASE, {"verb": verb, names[0]: target})
    parts: list[str] = target.split("/")
    action: dict[str, Any] = {"verb": verb}
    if capability == "annotate" and len(parts) == len(names) + 1 and parts[-1] == "hard":
        action["hard"] = True
        parts.pop()
    if len(parts) != len(names):
        shape = "/".join(f"<{name}>" for name in names)
        raise Refused(f"the target fails the gateway's check: {capability} takes {shape}")
    return _checked(_ON_CLUSTER, action | dict(zip(names, parts, strict=True)))


def called(capability: str, arguments: dict[str, Any]) -> OnCluster:
    """The action one of the action tools was called for (homelab#4504), or Refused with the
    reason. The same check again, the protected namespaces included."""
    verb, _ = CAPABILITIES[capability]
    return _checked(_ON_CLUSTER, arguments | {"verb": verb})


def target_of(capability: str, action: Requested) -> str:
    """The target a request names this action by: `requested` turns it back into the action."""
    _, names = CAPABILITIES[capability]
    parts = [str(getattr(action, name)) for name in names]
    if isinstance(action, Annotate) and action.hard:
        parts.append("hard")
    return "/".join(parts)


def _checked[A: Requested](known: TypeAdapter[A], action: dict[str, Any]) -> A:
    """The action, as one of the known ones, once every field passed, and its namespace when it
    has one."""
    try:
        parsed = known.validate_python(action)
    except ValidationError as error:
        raise Refused(f"the action fails the gateway's check: {first_error(error)}") from None
    if not isinstance(parsed, OffCluster):
        _check_namespace(parsed)
    return parsed


def _check_namespace(action: OnCluster) -> None:
    if isinstance(action, Annotate | PauseSync):
        if action.namespace != ARGOCD_NAMESPACE:
            does = "refreshes" if isinstance(action, Annotate) else "pauses the sync of"
            raise Refused(f"the gateway {does} Applications in argocd only")
    elif action.namespace in PROTECTED_NAMESPACES:
        raise Refused(f"the gateway does not act in {action.namespace}, a protected namespace")


def first_error(error: ValidationError) -> str:
    """The first problem, by field and message: never the value, which is the caller's."""
    first = error.errors(include_url=False, include_input=False, include_context=False)[0]
    where = ".".join(str(part) for part in first["loc"]) or "action"
    return f"{where}: {first['msg']}"
