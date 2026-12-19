"""Validate the two-sided binding between a simulation and its published release."""

import os
import re


def matches(mode, actual, requested):
    if requested is None:
        return mode in ("operational", "retrospective") and actual is None
    return (
        mode == "simulation"
        and actual == requested
        and bool(re.fullmatch("sim-[0-9a-f]{32}", requested))
        and os.getenv("LIVE_SIMULATION_ENABLED", "").lower() == "true"
        and os.getenv("LIVE_SIMULATION_GOLD_ENABLED", "").lower() == "true"
    )


def identity(sid):
    return {"simulation_id": sid} if sid else {}
