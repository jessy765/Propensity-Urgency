"""Region normalization utilities for the RM Recommendation Engine.

Problem:
    lead_master.REGION and rm_profile.RM_REGION come from different sources and
    have inconsistencies:
        - Case differences: "MM West and Canada" vs "MM West And Canada"
        - Leading/trailing whitespace and extra internal spaces
        - Blank or whitespace-only values that should be treated as NULL

This module provides a single normalization function that both sides pass
through before comparison, ensuring a fair apples-to-apples match for the
RM3 Geographic Proximity "Good Fit" tier.
"""

import re
from typing import Optional


def normalize_region(region: Optional[str]) -> Optional[str]:
    """Normalize a region string for consistent comparison.

    Steps:
        1. Strip leading/trailing whitespace.
        2. Collapse runs of internal whitespace to a single space.
        3. Convert to lowercase for case-insensitive comparison.
        4. Return None if the result is empty after stripping.

    Examples:
        "MM West and Canada" -> "mm west and canada"
        "MM West And Canada" -> "mm west and canada"
        "  CREB CDB  "        -> "creb cdb"
        "   "                -> None
        ""                 -> None
        None               -> None
    """
    if region is None:
        return None

    # Strip whitespace and collapse multiple spaces into a single space
    cleaned = re.sub(r"\s+", " ", str(region).strip())

    if not cleaned:
        return None

    # Return normalized lowercase string
    return cleaned.lower()