"""Sandbox usage and cost APIs backed by the Rust cloud SDK.

Money amounts are integers in minor currency units (for example cents).
Quantities and compute units are ``Decimal`` so no precision is lost.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_camel

from tensorlake.cloud_client import CloudClient

UsageLookback = Literal["1d", "7d", "30d"]
"""How far back to read instead of the current billing period."""

_LOOKBACKS = ("1d", "7d", "30d")


class UsageError(RuntimeError):
    """Raised when the usage client is missing configuration or input is invalid."""


class _Model(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class UsageChargeResources(_Model):
    cpu_amount_minor: int
    memory_amount_minor: int
    sandbox_storage_amount_minor: int
    snapshot_storage_amount_minor: int


class UsageCharge(_Model):
    """Metered usage, excluding subscription fees and tax."""

    currency: str
    amount_minor: int
    resources: UsageChargeResources


class IncludedUsage(_Model):
    """Plan allowance consumption, valued at the overage rate."""

    currency: str
    included_amount_minor: int
    period_used_amount_minor: int
    range_usage_amount_minor: int
    period_start: str
    period_end: str


class ProjectComputeUnits(_Model):
    project_id: str
    project_name: str
    compute_units: Decimal


class UsageSummary(_Model):
    """Organization usage totals for a window."""

    window_start: str
    window_end: str
    compute_units: Decimal
    usage_charge: UsageCharge | None = None
    """``None`` when the organization has no metered price, and on plans with
    included usage (Pro, Enterprise) when the window is not inside the current
    billing period. Use ``usage_value`` then."""
    included_usage: IncludedUsage | None = None
    usage_value: UsageCharge | None = None
    """Usage valued at the plan's overage rate, before included usage. Set for
    every window on plans with included usage, ``None`` otherwise."""
    running_sandboxes: int
    projects: list[ProjectComputeUnits]


class UsageProject(_Model):
    project_id: str
    project_name: str


class ResourceUsage(_Model):
    quantity: Decimal
    unit: str
    """``vCPU-hour``, ``GiB-hour`` or ``GiB``."""
    attributed_amount_minor: int | None = None
    usage_value_amount_minor: int | None = None


class SandboxResourceUsage(_Model):
    cpu: ResourceUsage
    memory: ResourceUsage
    sandbox_storage: ResourceUsage
    snapshot_storage: ResourceUsage
    network_egress: ResourceUsage


class SandboxUsage(_Model):
    """Usage of one sandbox and its share of the organization's usage charge."""

    sandbox_id: str
    project: UsageProject | None = None
    """``None`` for usage whose project no longer exists."""
    attributed_amount_minor: int | None = None
    usage_value_amount_minor: int | None = None
    resources: SandboxResourceUsage


class UsageAmount(_Model):
    currency: str
    amount_minor: int


class AttributedUsageCharge(_Model):
    currency: str
    amount_minor: int
    basis: str
    """``invoice`` for a finalized invoice, ``current_price_estimate`` otherwise."""


class _UsageExportWindow(_Model):
    """Inclusive totals shared by the sandbox and snapshot exports."""

    window_start: str
    window_end: str
    attributed_usage_charge: AttributedUsageCharge | None = None
    """The charge across both exports. ``None`` when the organization has no metered price, and
    on plans with included usage when the window is not inside the current
    billing period."""
    included_usage: IncludedUsage | None = None
    attributed_usage_value: UsageAmount | None = None
    """Usage at the plan's overage rate. Set for every window on plans with included usage."""


class SandboxUsageExport(_UsageExportWindow):
    """Compute, disk and network usage by sandbox."""

    sandboxes: list[SandboxUsage]


class SnapshotUsage(ResourceUsage):
    """Billed storage for one logical snapshot."""

    snapshot_id: str
    project: UsageProject | None = None


class SnapshotUsageExport(_UsageExportWindow):
    """Storage usage by project and logical snapshot."""

    snapshots: list[SnapshotUsage]


def _non_empty_env(name: str) -> str | None:
    value = os.environ.get(name, "").strip()
    return value or None


class UsageClient:
    """Read an organization's sandbox usage and cost.

    Every read covers the current billing period, unless you set either
    ``last`` (``"1d"``, ``"7d"`` or ``"30d"``) or a range with ``from_date``
    and an optional ``to_date``. A range without ``to_date`` runs through now.
    The server serves ranges that start inside the current billing period or
    the last 30 days, whichever starts earlier.

    Naive datetimes are read as local time, like ``datetime.astimezone()``.
    """

    def __init__(
        self,
        api_key: str | None = None,
        organization_id: str | None = None,
        api_url: str | None = None,
    ):
        """Create a usage client.

        Args:
            api_key: Tensorlake API key. Defaults to ``TENSORLAKE_API_KEY``.
            organization_id: Organization to read. Defaults to
                ``TENSORLAKE_ORGANIZATION_ID``.
            api_url: Cloud API URL. Defaults to ``TENSORLAKE_API_URL``.
        """
        token = api_key or _non_empty_env("TENSORLAKE_API_KEY")
        if not token:
            raise UsageError("Missing TENSORLAKE_API_KEY credentials.")
        self._organization_id = organization_id or _non_empty_env(
            "TENSORLAKE_ORGANIZATION_ID"
        )
        if not self._organization_id:
            raise UsageError(
                "An organization ID is required. Pass organization_id or set "
                "TENSORLAKE_ORGANIZATION_ID."
            )
        self._client = CloudClient(
            api_url=api_url
            or _non_empty_env("TENSORLAKE_API_URL")
            or "https://api.tensorlake.ai",
            api_key=token,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "UsageClient":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def summary(
        self,
        last: UsageLookback | None = None,
        from_date: datetime | None = None,
        to_date: datetime | None = None,
    ) -> UsageSummary:
        """Organization usage totals for the window."""
        raw = self._client.sandbox_usage_summary_json(
            self._organization_id, *_window(last, from_date, to_date)
        )
        return UsageSummary.model_validate(json.loads(raw))

    def sandboxes(
        self,
        last: UsageLookback | None = None,
        from_date: datetime | None = None,
        to_date: datetime | None = None,
    ) -> SandboxUsageExport:
        """Usage and attributed cost of every sandbox that ran in the window.

        The server computes the attribution once and returns every sandbox in
        one response.
        """
        raw = self._client.sandbox_usage_export_json(
            self._organization_id, *_window(last, from_date, to_date)
        )
        return SandboxUsageExport.model_validate(json.loads(raw))

    def snapshots(
        self,
        last: UsageLookback | None = None,
        from_date: datetime | None = None,
        to_date: datetime | None = None,
    ) -> SnapshotUsageExport:
        """Billed storage by logical snapshot, including retained shared data.

        The export header includes all sandbox and snapshot usage. Add the
        detail amounts from both exports to reconcile with that total.
        """
        raw = self._client.snapshot_usage_export_json(
            self._organization_id, *_window(last, from_date, to_date)
        )
        return SnapshotUsageExport.model_validate(json.loads(raw))


def _window(
    last: str | None, from_date: datetime | None, to_date: datetime | None
) -> tuple[str | None, str | None, str | None]:
    if last is not None:
        if from_date is not None or to_date is not None:
            raise UsageError("last can't be combined with from_date or to_date")
        if last not in _LOOKBACKS:
            raise UsageError(
                f"last must be one of {', '.join(_LOOKBACKS)}; got {last!r}"
            )
    if to_date is not None and from_date is None:
        raise UsageError("to_date requires from_date")
    return last, _utc_iso(from_date), _utc_iso(to_date)


def _utc_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise UsageError(f"expected a datetime, got {type(value).__name__}")
    return value.astimezone(timezone.utc).isoformat()
