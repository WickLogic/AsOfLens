"""Compatibility alias for :mod:`asoflens.query.research`."""

import sys

from .query import research as _research

sys.modules[__name__] = _research
