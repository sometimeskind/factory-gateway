"""The gateway's own check of a run's fields. It trusts nothing the board sends.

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

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, TypeAdapter, ValidationError

_DNS_LABEL = r"[a-z0-9]([-a-z0-9]*[a-z0-9])?"
Label = Annotated[str, StringConstraints(max_length=63, pattern=rf"^{_DNS_LABEL}$")]
Subdomain = Annotated[
    str, StringConstraints(max_length=253, pattern=rf"^{_DNS_LABEL}(\.{_DNS_LABEL})*$")
]

VERBS = ("rollout restart", "create job", "annotate")

# homelab#3712: no request of the gateway's is admitted in these. `argocd` is among them
# but for the refresh annotation on an Application, the one thing the gateway does there.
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


Action = RolloutRestart | CreateJob | Annotate
_ACTION: TypeAdapter[Action] = TypeAdapter(
    Annotated[RolloutRestart | CreateJob | Annotate, Field(discriminator="verb")]
)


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
    try:
        parsed = _ACTION.validate_python(action)
    except ValidationError as error:
        raise Refused(f"the action fails the gateway's check: {_first_error(error)}") from None
    if isinstance(parsed, Annotate):
        if parsed.namespace != ARGOCD_NAMESPACE:
            raise Refused("the gateway refreshes Applications in argocd only")
    elif parsed.namespace in PROTECTED_NAMESPACES:
        raise Refused(f"the gateway does not act in {parsed.namespace}, a protected namespace")
    return parsed


def _first_error(error: ValidationError) -> str:
    """The first problem, by field and message: never the value, which is the board's."""
    first = error.errors(include_url=False, include_input=False, include_context=False)[0]
    where = ".".join(str(part) for part in first["loc"]) or "action"
    return f"{where}: {first['msg']}"
