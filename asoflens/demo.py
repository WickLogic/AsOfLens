"""Compatibility alias for :mod:`asoflens.datasets.demo`."""

import sys

from .datasets import demo as _demo

sys.modules[__name__] = _demo
