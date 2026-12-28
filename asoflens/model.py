"""Compatibility alias for :mod:`asoflens.datasets.model`."""

import sys

from .datasets import model as _model

sys.modules[__name__] = _model
