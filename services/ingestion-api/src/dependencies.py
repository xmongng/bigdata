from functools import lru_cache

from .adapters import create_outbox

get_outbox = lru_cache(maxsize=1)(create_outbox)
