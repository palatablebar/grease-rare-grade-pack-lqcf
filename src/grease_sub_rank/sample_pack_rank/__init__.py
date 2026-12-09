"""Compatibility alias package; canonical implementation is ``sample_package``."""

from __future__ import annotations

from grease_sub_rank.sample_package import *  # noqa: F401,F403
from grease_sub_rank.sample_package import (  # noqa: F401
    OrderBoardReport,
    PackagePolicy,
    SamplePackage,
    build_order_board,
    load_sample_package,
    run_sample_package,
)

__all__ = list(getattr(__import__("grease_sub_rank.sample_package", fromlist=["__all__"]), "__all__", []))
