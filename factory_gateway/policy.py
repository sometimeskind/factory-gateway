"""Which stage's run may be granted which capability: the policy table (homelab#4470).

The table is `policy.toml`, beside this file and in the image, so a change to it is a pull
request here. It is read once, at the start, and a table that can't be read in full is no
table: the process stops. A stage or a capability with no row is `never`.

The table can only narrow. What `actions.py` refuses, a protected namespace among it, is
refused before the table is asked. A `web-search` row can only be `never`: there is no search
provider yet (homelab#4556).

An `auto` row grants what it allows. An `approver` row leaves it to an approver run
(homelab#4558, approver.py), within the same maximum time and argument rules.
"""

from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from importlib import resources
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, TypeAdapter, ValidationError

from factory_gateway.actions import CAPABILITIES, WEB_SEARCH, Requested, first_error

# The longest time limit a run may ask for and a row may allow.
MAX_MINUTES = 240


class PolicyError(Exception):
    """The table can't be used."""


class Row(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    decision: Literal["auto", "approver", "never"]
    max_minutes: Annotated[int, Field(ge=1, le=MAX_MINUTES)]
    # By an argument's name, the only values it may have. One that is not named here has no
    # rule but the gateway's own check.
    arguments: dict[str, Annotated[list[str | bool], Field(min_length=1)]] = {}


_Stage = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]{0,39}$")]
_TABLE: TypeAdapter[dict[str, dict[str, Row]]] = TypeAdapter(dict[_Stage, dict[str, Row]])


@dataclass(frozen=True)
class Policy:
    """The rows, by stage and then by capability."""

    rows: Mapping[str, Mapping[str, Row]]

    def refusal(self, stage: str, capability: str, action: Requested, minutes: int) -> str | None:
        """Why the table does not allow this action to a run of this stage; None when a row
        allows it, by itself or with an approver (`needs_approver`)."""
        row = self.rows.get(stage, {}).get(capability)
        if row is None or row.decision == "never":
            return f"the policy table never allows {capability} to the stage {stage}"
        if minutes > row.max_minutes:
            return (
                f"the policy table allows {capability} to the stage {stage} "
                f"for at most {row.max_minutes} minutes"
            )
        for name, allowed in row.arguments.items():
            if getattr(action, name) not in allowed:
                return (
                    f"the policy table does not allow this {name} "
                    f"for {capability} to the stage {stage}"
                )
        return None

    def needs_approver(self, stage: str, capability: str) -> bool:
        """Whether what the row allows also needs an approver run's approval."""
        row = self.rows.get(stage, {}).get(capability)
        return row is not None and row.decision == "approver"


def load(text: str) -> Policy:
    """The table in `text`, or PolicyError when any of it is not as the gateway knows it."""
    try:
        rows = _TABLE.validate_python(tomllib.loads(text))
    except tomllib.TOMLDecodeError as error:
        raise PolicyError(f"the policy table is not TOML: {error}") from None
    except ValidationError as error:
        raise PolicyError(f"the policy table: {first_error(error)}") from None
    for stage, capabilities in rows.items():
        for capability, row in capabilities.items():
            if capability not in CAPABILITIES:
                raise PolicyError(f"the policy table: {stage} has no capability {capability}")
            if capability == WEB_SEARCH and row.decision != "never":
                raise PolicyError(
                    f"the policy table: {stage}.{capability} can only be never: "
                    "the gateway has no search provider"
                )
            for name in row.arguments:
                if name not in _arguments(capability):
                    raise PolicyError(
                        f"the policy table: {stage}.{capability} has no argument {name}"
                    )
    return Policy(rows)


def shipped() -> Policy:
    """The table in the image."""
    return load(resources.files("factory_gateway").joinpath("policy.toml").read_text("utf-8"))


def _arguments(capability: str) -> tuple[str, ...]:
    _, names = CAPABILITIES[capability]
    return (*names, "hard") if capability == "annotate" else names
