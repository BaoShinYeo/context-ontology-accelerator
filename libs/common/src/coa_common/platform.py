# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Deployment platform selection.

``COA_PLATFORM`` picks the backend family every provider factory builds:
``aws`` (default, the managed-service stack) or ``onprem`` (self-hosted
open-source services on Kubernetes).
"""

from __future__ import annotations

import os
from enum import StrEnum

PLATFORM_ENV = "COA_PLATFORM"


class Platform(StrEnum):
    """Supported deployment platforms."""

    AWS = "aws"
    ONPREM = "onprem"


def get_platform() -> Platform:
    """Return the configured platform, defaulting to AWS.

    Raises:
        ValueError: If ``COA_PLATFORM`` is set to an unknown value. A typo must not
            silently fall back to AWS and send traffic to the wrong backends.
    """
    raw = os.environ.get(PLATFORM_ENV, "").strip().lower()
    if not raw:
        return Platform.AWS
    try:
        return Platform(raw)
    except ValueError:
        allowed = ", ".join(p.value for p in Platform)
        raise ValueError(f"{PLATFORM_ENV}={raw!r} is not one of: {allowed}") from None


def is_onprem() -> bool:
    """Return True when running on the self-hosted open-source stack."""
    return get_platform() is Platform.ONPREM
