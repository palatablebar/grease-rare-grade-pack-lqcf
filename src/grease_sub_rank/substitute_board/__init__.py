"""Compatibility alias package for the sample-package whole-order board.

The canonical implementation lives in ``grease_sub_rank.sample_package``; this
package re-exports its public facade so alternate entry-point naming resolves.
"""

from __future__ import annotations

from grease_sub_rank.sample_package import *  # noqa: F401,F403
from grease_sub_rank.sample_package import (  # noqa: F401
    OrderBoardReport,
    PackagePolicy,
    SamplePackage,
    build_order_board,
    load_sample_package,
    run_sample_package,
    generate_extreme_temp_package,
)

__all__ = [name for name in getattr(__import__("grease_sub_rank.sample_package", fromlist=["__all__"]), "__all__", [])]
