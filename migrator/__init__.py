"""Small-cluster batch job migrator.

A deterministic discrete-event simulator that wires together:

* job scheduling (late task submissions during decommission),
* a segment manifest (only fully persisted segments are eligible),
* fenced, idempotent segment migration with retries,
* source reclamation / node free,

and compares *pointwise segment takeover* against *wait-for-whole-batch*
barrier migration on temporary space and node-free time.

The package is stdlib-only. Entry point: ``python -m migrator``.
"""

__version__ = "1.0.0"
