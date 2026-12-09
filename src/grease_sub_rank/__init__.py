"""Industrial grease substitute retrieval and batch-invariant re-ranking package."""

from __future__ import annotations

__all__ = [
    "__version__",
    "run_sample_package",
    "build_order_board",
    "load_sample_package",
    "generate_extreme_temp_package",
]

__version__ = "0.1.0"

# Convenience re-exports for the sample-package whole-order board entry point.
# Imported lazily-ish at package import; the subpackage has no dependency on
# the top-level package beyond normal package initialization.
from grease_sub_rank.sample_package import (  # noqa: E402
    build_order_board,
    generate_extreme_temp_package,
    load_sample_package,
    run_sample_package,
)
