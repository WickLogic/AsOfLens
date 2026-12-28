"""Compatibility alias for :mod:`asoflens.storage.store`."""

import sys

from .storage import store as _store

sys.modules[__name__] = _store
