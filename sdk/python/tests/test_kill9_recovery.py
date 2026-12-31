"""End-to-end pytest wrapper for the Milestone 1 kill -9 crash recovery test."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

CHAOS_DIR = Path(__file__).resolve().parents[3] / "chaos"
if str(CHAOS_DIR) not in sys.path:
    sys.path.insert(0, str(CHAOS_DIR))

from verify_kill9_replay import run_kill9_verification


@pytest.mark.asyncio
async def test_kill9_crash_recovery_zero_duplicates() -> None:
    if not os.environ.get("RUN_E2E_KILL9"):
        pytest.skip("Set RUN_E2E_KILL9=1 (with PostgreSQL running) to execute live kill -9 E2E test")

    report = await run_kill9_verification()
    assert report["status"] == "RUN_STATUS_COMPLETED"
    assert report["tool_counts"] == {
        "step1_fetch_order": 1,
        "step3_reserve_inventory": 1,
        "step5_finalize_receipt": 1,
    }
    assert report["llm_counts"] == {
        "step2_risk_check": 1,
        "step4_draft_notice": 1,
    }
    assert report["event_count"] == 6
