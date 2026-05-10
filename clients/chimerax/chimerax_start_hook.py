"""ChimeraX startup hook — auto-subscribe to the local broker.

Drop this file into your ChimeraX startup directory (default ~/chimerax_start/,
or override with the CHIMERAX_START env var) to have the broker subscriber
spin up every time ChimeraX launches:

    cp clients/chimerax/chimerax_start_hook.py ~/chimerax_start/broker.py
    # — or —
    ln -sf ~/data/dev/broker/clients/chimerax/chimerax_start_hook.py \\
           ~/chimerax_start/broker.py

ChimeraX exec's every .py file in that directory at session-start with
`session` provided in the globals — same calling convention as `runscript`.

To temporarily disable, rename the installed file:
    mv ~/chimerax_start/broker.py{,.off}

To stop the subscriber inside a session without disabling auto-start:
    runscript "~/data/dev/broker/clients/chimerax/chimerax_broker.py stop"

The actual subscriber lives in chimerax_broker.py next door. This file just
imports it and calls start() with defaults so it doesn't trip over argparse
parsing whatever sys.argv ChimeraX was launched with.
"""

import os
import sys

_BROKER_CHIMERAX_DIR = os.path.expanduser("~/data/dev/broker/clients/chimerax")
if _BROKER_CHIMERAX_DIR not in sys.path:
    sys.path.insert(0, _BROKER_CHIMERAX_DIR)

try:
    import chimerax_broker
    chimerax_broker.start(
        session,                                       # noqa: F821 (provided by ChimeraX)
        chimerax_broker.DEFAULT_HOST,
        chimerax_broker.DEFAULT_PORT,
        [t.strip() for t in chimerax_broker.DEFAULT_TOPICS.split(",") if t.strip()],
    )
except Exception as e:
    # Don't break ChimeraX startup if the broker code has an issue.
    session.logger.warning(f"broker startup failed: {e}")  # noqa: F821
