"""Compatibility alias for :mod:`asoflens.sources.ftshare.api`."""

import sys

from .sources.ftshare import api as _api

sys.modules[__name__] = _api
