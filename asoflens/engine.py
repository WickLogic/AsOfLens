"""Compatibility alias for :mod:`asoflens.query.engine`."""

import sys

from .query import engine as _engine

sys.modules[__name__] = _engine
