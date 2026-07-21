"""Evaluation tiers (§7). Each tier inspects materialized branch state (P4) and returns a
TierResult. Tier depth is selected by the risk score (P6); the runner orchestrates them.
"""

from .tier0_structural import run_tier0
from .tier1_dq import run_tier1
from .tier2_statistical import run_tier2

__all__ = ["run_tier0", "run_tier1", "run_tier2"]
