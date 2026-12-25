"""hbpurseapi Phase 1 — purse copy kind + fail-closed plan semantics + caller-
visible warnings (F14, F12).

Covers the purse journal half of ``services.resume_service``:

  * ``_expected_purse_name`` — the PINNED contract v1 naming
    (``<state stem>.purse.json``), incl. subdir / multi-dot cases.
  * ``_validate_purse`` — the source-file guard (read errors, zero-length, JSON
    syntax, sha256) that delegates the envelope to P2's formal purse contract
    (``services.purse_envelope_contract``); the envelope rules themselves are
    spec-tested in ``test_copyforward_purse_envelope.py``.
  * ``compute_copy_plan`` purse planning — the four fail-closed cases:
      valid -> copied (byte-exact + manifest entry),
      invalid -> PURSE_INVALID abort,
      absent + state marker -> PURSE_MISSING abort,
      absent + no marker -> bootstrap_pending + structured warning.
  * F12 — a fresh-seed decision lands in ``structured_warnings`` (was prose-only)
    and reaches the preview response.
  * F14 — an orphan ``*.json`` / ``*.purse.json`` in the source produces a log
    line + a manifest note, no behavior change otherwise.
  * a non-ladder controller with no purse resumes exactly as today (regression).
  * end-to-end deploy: the purse lands byte-identical before ``containers.create``
    and the written manifest carries the purse entry; a marker-less source
    surfaces ``PURSE_BOOTSTRAP_PENDING`` on the deploy response.

EVERY expected value is derived from the PINNED "Purse journal contract v1" and
the phase spec, never captured by running the validator. All filesystem via
``tmp_path``; Docker/DB are mocks; nothing live is touched.
"""

import hashlib
import json
import logging
import os
import shutil
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import yaml
from docker.errors import NotFound

from database.models import BotRun
from database.repositories.bot_run_repository import REQUIRED_RETIREMENT_EVIDENCE
from docker_stand_in import with_vpn
from ledger_fixtures import (
    checkpoint_record,
    opening_epoch_record,
    reseed_epoch_record,
    file_of_the_running_build,
    running_build_journal,
    running_build_ledger,
    valid_ledger_payload,
    valid_purse_payload,
)
from models import V2ControllerDeployment
from services.docker_service import DockerService
from services.resume_service import (
    CopyPlan,
    ResolvedSource,
    ResumeAbortReason,
    ResumeError,
    _expected_purse_name,
    _show_orders_left_open,
    _validate_purse,
    compute_copy_plan,
    preview_resume,
    _execute_copy_plan,
)
from test_copyforward_copyset import link_dir_out_of_tree, put_a_link_to_a_file
from test_retirement_fsm import RealSqliteDBManager
from utils.bot_archiver import BotArchiver

# The staged config a purse fixture's identity agrees with — controller_name /
# trading_pair resolve to these engine-compared values (see the P2 purse envelope
# contract). ``valid_purse_payload`` defaults to exactly this name + pair.
PURSE_STAGED_CONFIG = {
    "id": "ctrl_a",
    "controller_name": "range_inventory_ladder",
    "trading_pair": "XMR-USDT",
}


# ===========================================================================
# Plan-level helpers (mirroring tests/test_copyforward_copyset.py)
# ===========================================================================

def make_dep(extra_paths=None, allow_absolute_state_file_name=False):
    return SimpleNamespace(
        resume_extra_paths=extra_paths,
        allow_absolute_state_file_name=allow_absolute_state_file_name,
    )


def make_source(tmp_path, name="SRC"):
    inst = tmp_path / "instances" / name
    data = inst / "data"
    data.mkdir(parents=True, exist_ok=True)
    return ResolvedSource(
        instance_name=name, data_dir=data, instance_dir=inst, origin="instances"
    )


def new_instance(tmp_path, name="NEW"):
    return tmp_path / "instances" / name


def write_controller(new_instance_dir, filename, *, controller_id,
                     state_file_name=None, controller_name="range_inventory_ladder", trading_pair="XMR-USDT"):
    cdir = new_instance_dir / "conf" / "controllers"
    cdir.mkdir(parents=True, exist_ok=True)
    doc = {
        "id": controller_id,
        "controller_name": controller_name,
        "controller_type": "market_making",
        "connector_name": "nonkyc",
        "trading_pair": trading_pair,
    }
    if state_file_name is not None:
        doc["state_file_name"] = state_file_name
    (cdir / filename).write_text(yaml.safe_dump(doc), encoding="utf-8")


def write_ledger(source, filename, *, owner_id=..., ledger_controller_id="ctrl_a",
                 ledger_overrides=None):
    """Write a VALID engine-envelope ledger (+ optional .owner). ``owner_id=...``
    (sentinel) means no sidecar. ``ledger_overrides`` merges extra keys — e.g. the
    ``purse_initialized`` bridge marker (the envelope tolerates unknown keys)."""
    payload = valid_ledger_payload(ledger_controller_id)
    if ledger_overrides:
        payload.update(ledger_overrides)
    p = source.data_dir / filename
    p.write_text(json.dumps(payload), encoding="utf-8")
    if owner_id is not ...:
        marker = {"pid": 1}
        if owner_id is not None:
            marker["controller_id"] = owner_id
        (source.data_dir / f"{filename}.owner").write_text(
            json.dumps(marker, sort_keys=True), encoding="utf-8"
        )
    return p


def write_purse(source, filename, payload=None, *, raw=None):
    """Write a purse journal. ``raw`` (an explicit string/bytes) writes verbatim
    (truncated-JSON case); otherwise ``payload`` (default: a valid purse) is
    JSON-encoded. Returns the bytes written (for byte-exact assertions)."""
    p = source.data_dir / filename
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
    else:
        data = json.dumps(payload if payload is not None else valid_purse_payload()).encode("utf-8")
    p.write_bytes(data)
    return data


def kinds(plan, kind):
    return [it for it in plan.items if it.kind == kind]


# ===========================================================================
# 1.  _expected_purse_name — PINNED contract naming
# ===========================================================================

class TestExpectedPurseName:
    @pytest.mark.parametrize(
        "ledger, purse",
        [
            ("range_inventory_ladder_xmr_usdt.json", "range_inventory_ladder_xmr_usdt.purse.json"),
            ("range_inventory_ladder_ctrl_a.json", "range_inventory_ladder_ctrl_a.purse.json"),
            ("my_ledger.json", "my_ledger.purse.json"),
            # Multi-dot: only the final .json is the extension (engine's Path.stem).
            ("a.b.json", "a.b.purse.json"),
        ],
    )
    def test_top_level_names(self, ledger, purse):
        assert _expected_purse_name(ledger) == purse

    def test_subdir_keeps_directory(self):
        # sub/x.json lives in sub/, so its purse does too.
        assert _expected_purse_name(os.path.join("sub", "x.json")) == os.path.join(
            "sub", "x.purse.json"
        )


# ===========================================================================
# 2.  _validate_purse — the source-file guard around P2's formal contract
# ===========================================================================
#
# The envelope RULES are spec-tested against ``classify_purse_envelope`` directly
# in ``test_copyforward_purse_envelope.py``. Here we only pin ``_validate_purse``'s
# own responsibilities: it returns the SOURCE sha256 on a valid journal and it
# delegates the envelope (a formal-contract rejection must abort PURSE_INVALID).

class TestValidatePurseHelper:
    def test_validate_purse_returns_source_sha(self, tmp_path):
        # A valid journal whose identity agrees with the staged config -> the source
        # file's sha256 (computed from the bytes on disk, not re-read).
        src = make_source(tmp_path)
        data = write_purse(src, "p.purse.json", valid_purse_payload("ctrl_a"))
        assert _validate_purse(
            src.data_dir / "p.purse.json", "ctrl_a", PURSE_STAGED_CONFIG
        ) == hashlib.sha256(data).hexdigest()

    def test_validate_purse_delegates_to_formal_contract(self, tmp_path):
        # A formal-contract-only rejection (wrong controller_name — the P1 minimal
        # check never compared it) must raise PURSE_INVALID through _validate_purse,
        # proving the source-file guard delegates to the formal envelope.
        src = make_source(tmp_path)
        write_purse(
            src, "p.purse.json", valid_purse_payload("ctrl_a", controller_name="not_the_ladder")
        )
        with pytest.raises(ResumeError) as exc:
            _validate_purse(src.data_dir / "p.purse.json", "ctrl_a", PURSE_STAGED_CONFIG)
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID


# ===========================================================================
# 3.  compute_copy_plan — valid purse copied byte-exact + manifest entry
# ===========================================================================

class TestValidPurseCopied:
    def test_purse_queued_alongside_ledger_and_recorded(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        purse_bytes = write_purse(
            src, "range_inventory_ladder_ctrl_a.purse.json", valid_purse_payload("ctrl_a")
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())

        # Ledger + owner + purse all queued as first-class copy items.
        assert {it.kind for it in plan.files_to_copy} == {"ledger", "owner", "purse"}
        purse_items = kinds(plan, "purse")
        assert len(purse_items) == 1
        assert purse_items[0].src == src.data_dir / "range_inventory_ladder_ctrl_a.purse.json"
        assert purse_items[0].dst == new / "data" / "range_inventory_ladder_ctrl_a.purse.json"
        assert purse_items[0].controller_id == "ctrl_a"

        # Manifest purse entry: copied + the SOURCE sha256.
        assert plan.purse_decisions == [
            {
                "controller_id": "ctrl_a",
                "kind": "purse",
                "decision": "copied",
                "purse_name": "range_inventory_ladder_ctrl_a.purse.json",
                "sha256": hashlib.sha256(purse_bytes).hexdigest(),
            }
        ]
        # No bootstrap warning when the purse is actually present.
        assert [w for w in plan.structured_warnings if w["code"] == "PURSE_BOOTSTRAP_PENDING"] == []

    def test_execute_copy_lands_purse_byte_exact(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        purse_bytes = write_purse(
            src, "range_inventory_ladder_ctrl_a.purse.json", valid_purse_payload("ctrl_a")
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())
        files = _execute_copy_plan(plan, new / "data")

        landed = (new / "data" / "range_inventory_ladder_ctrl_a.purse.json").read_bytes()
        assert landed == purse_bytes
        assert hashlib.sha256(landed).hexdigest() == hashlib.sha256(purse_bytes).hexdigest()
        by_name = {f["name"]: f for f in files}
        assert "range_inventory_ladder_ctrl_a.purse.json" in by_name
        assert by_name["range_inventory_ladder_ctrl_a.purse.json"]["sha256"] == (
            hashlib.sha256(purse_bytes).hexdigest()
        )

    def test_custom_state_file_name_purse_derived(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "my_ledger.json", owner_id="ctrl_b", ledger_controller_id="ctrl_b")
        write_purse(src, "my_ledger.purse.json", valid_purse_payload("ctrl_b"))
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_b", state_file_name="my_ledger.json")

        plan = compute_copy_plan(new, src, make_dep())

        assert kinds(plan, "purse")[0].dst == new / "data" / "my_ledger.purse.json"
        assert plan.purse_decisions[0]["decision"] == "copied"


# ===========================================================================
# 4.  Invalid purse -> PURSE_INVALID abort (fail-closed)
# ===========================================================================

class TestInvalidPurseAborts:
    def _plan(self, tmp_path, purse_payload=None, raw=None):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        write_purse(
            src, "range_inventory_ladder_ctrl_a.purse.json", purse_payload, raw=raw
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        return new, src

    def test_bad_schema_version_aborts(self, tmp_path):
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", purse_schema_version=2))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_wrong_controller_id_aborts(self, tmp_path):
        new, src = self._plan(tmp_path, valid_purse_payload("SOMEONE_ELSE"))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_non_monotonic_seq_aborts(self, tmp_path):
        recs = [opening_epoch_record(seq=2), opening_epoch_record(seq=1, epoch_id="epoch-2")]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    @pytest.mark.parametrize("key", ["controller_name", "trading_pair", "sequence"])
    def test_missing_top_level_key_aborts(self, tmp_path, key):
        # CDX-R01 wire-through: a journal missing a pinned top-level key the engine
        # requires must ABORT the plan (PURSE_INVALID), not be copied forward.
        payload = valid_purse_payload("ctrl_a")
        payload.pop(key)
        new, src = self._plan(tmp_path, payload)
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_first_seq_not_one_aborts(self, tmp_path):
        # CDX-R01 wire-through: a single-record journal whose first seq is 2 is
        # 1-based-invalid; the engine refuses it, so the plan aborts fail-closed.
        recs = [opening_epoch_record(seq=2)]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_seq_regression_after_valid_first_aborts(self, tmp_path):
        # Wire-through for the strictly-increasing guard (:433 ``seq <= prev_seq``),
        # distinct from test_first_seq_not_one_aborts (that trips the 1-based guard).
        # A VALID first record (seq 1) then a 3->2 regression, top-level sequence
        # still the highest (4): the ONLY invalidity is the mid-journal drop, so a
        # ``<=``->``==`` mutation lets this journal through — this test catches it,
        # which the [2, 1] first-seq fixtures could not (seq-regression audit).
        recs = [
            opening_epoch_record(seq=s, epoch_id=f"epoch-{i}")
            for i, s in enumerate([1, 3, 2, 4])
        ]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_overflow_ts_aborts(self, tmp_path):
        # Wire-through for the never-raises contract: an overflow-sized integer ts
        # (a 400-digit int) is parseable JSON but unrepresentable as a float. The
        # formal contract must convert the OverflowError to a STRUCTURED PURSE_INVALID
        # abort end-to-end, never let it escape as an opaque 500 (overflow-ts audit).
        recs = [opening_epoch_record(seq=1, ts=10 ** 400)]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    # -- P2 wire-through: the plan path now rejects via the FORMAL contract --
    # Each case below passes P1's minimal structural check (6 top-level keys,
    # version 1, matching controller_id, non-empty records, 1-based monotonic seq)
    # yet is a journal the ENGINE refuses to adopt. They therefore ABORT only
    # because ``_validate_purse`` delegates to ``classify_purse_envelope`` — the
    # P1 minimal check would have blessed and copied every one of them.

    def test_wrong_controller_name_aborts(self, tmp_path):
        # P1 minimal never compared controller_name; the formal contract does (:558).
        new, src = self._plan(
            tmp_path, valid_purse_payload("ctrl_a", controller_name="not_the_ladder")
        )
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_wrong_trading_pair_aborts(self, tmp_path):
        new, src = self._plan(
            tmp_path, valid_purse_payload("ctrl_a", trading_pair="BTC-USDT")
        )
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_sequence_value_mismatch_aborts(self, tmp_path):
        # The top-level `sequence` disagrees with the highest record seq — a VALUE
        # relationship P1 never checked, enforced by the formal contract (:608).
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", sequence=42))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_not_beginning_with_opening_epoch_aborts(self, tmp_path):
        # A reseed_epoch-first journal is structurally P1-valid but the engine
        # requires the journal to begin with an opening_epoch (:614).
        recs = [reseed_epoch_record(seq=1, epoch_id="epoch-1", prev_epoch_id=None)]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_checkpoint_referencing_unopened_epoch_aborts(self, tmp_path):
        # A checkpoint whose epoch was never opened — the formal contract's epoch
        # reference gate (:682) catches it; P1's minimal check never looked at kinds.
        recs = [
            opening_epoch_record(seq=1, epoch_id="epoch-1"),
            checkpoint_record(seq=2, epoch_id="epoch-404"),
        ]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_nan_money_field_aborts(self, tmp_path):
        # A NaN owned_quote in the opening epoch — the per-kind money-field parse
        # (:624-627) rejects it; P1's minimal check never parsed record fields.
        recs = [opening_epoch_record(seq=1, owned_quote=float("nan"))]
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", records=recs))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_truncated_json_aborts(self, tmp_path):
        new, src = self._plan(tmp_path, raw='{"purse_schema_version": 1, "records": [')
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_zero_length_aborts(self, tmp_path):
        new, src = self._plan(tmp_path, raw="")
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID

    def test_invalid_purse_is_never_copied(self, tmp_path):
        """The abort must leave nothing on disk: the deploy aborts before any copy."""
        new, src = self._plan(tmp_path, valid_purse_payload("ctrl_a", purse_schema_version=2))
        with pytest.raises(ResumeError):
            compute_copy_plan(new, src, make_dep())
        assert not (new / "data").exists()


# ===========================================================================
# 5.  Purse absent — marker aborts, no-marker bootstraps
# ===========================================================================

class TestPurseAbsent:
    def test_marker_present_but_purse_missing_aborts(self, tmp_path):
        src = make_source(tmp_path)
        # The state file declares a purse, but the journal is gone -> data loss.
        write_ledger(
            src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a",
            ledger_overrides={"purse_initialized": True},
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.PURSE_MISSING

    def test_no_marker_no_purse_bootstrap_pending(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())

        # The ledger still copies; the purse is bootstrap_pending.
        assert plan.decisions == {"ctrl_a": "copied"}
        assert plan.purse_decisions == [
            {
                "controller_id": "ctrl_a",
                "kind": "purse",
                "decision": "bootstrap_pending",
                "purse_name": "range_inventory_ladder_ctrl_a.purse.json",
            }
        ]
        # F12: bootstrap_pending is a STRUCTURED warning, not just prose.
        codes = [w["code"] for w in plan.structured_warnings]
        assert "PURSE_BOOTSTRAP_PENDING" in codes
        # Nothing purse-shaped queued for copy.
        assert kinds(plan, "purse") == []

    def test_marker_falsey_value_is_not_a_marker(self, tmp_path):
        """Only exactly ``true`` is the marker — a false/absent value bootstraps."""
        src = make_source(tmp_path)
        write_ledger(
            src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a",
            ledger_overrides={"purse_initialized": False},
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())
        assert plan.purse_decisions[0]["decision"] == "bootstrap_pending"


# ===========================================================================
# 6.  F12 — fresh-seed surfaces structurally (and in the preview)
# ===========================================================================

class TestFreshSeedStructured:
    def test_fresh_seed_in_structured_warnings(self, tmp_path):
        src = make_source(tmp_path)  # empty source data/
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_new")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_new": "fresh_seed"}
        # Would FAIL on today's prose-only ``_warn`` (the F12 fix).
        codes = [w["code"] for w in plan.structured_warnings]
        assert "RESUME_FRESH_SEED" in codes
        entry = next(w for w in plan.structured_warnings if w["code"] == "RESUME_FRESH_SEED")
        assert entry["controller_id"] == "ctrl_new"
        # Still in the prose channel too (unchanged behavior).
        assert any("fresh" in w.lower() for w in plan.warnings)


# ===========================================================================
# 7.  F14 — orphan visibility (log line + manifest note)
# ===========================================================================

class TestOrphanVisibility:
    def test_unidentified_json_noted(self, tmp_path, caplog):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        (src.data_dir / "mystery.json").write_text('{"foo": 1}', encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with caplog.at_level(logging.INFO, logger="services.resume_service"):
            plan = compute_copy_plan(new, src, make_dep())

        notes = [n for n in plan.orphan_notes if n["name"] == "mystery.json"]
        assert len(notes) == 1
        assert notes[0]["category"] == "unidentified_json"
        # The log line was emitted (one per orphan).
        assert any("mystery.json" in r.getMessage() for r in caplog.records)
        # Never copied, never a controller decision.
        assert "mystery.json" not in {it.src.name for it in plan.files_to_copy}
        assert "mystery.json" not in plan.decisions

    def test_orphan_purse_noted_not_mined_for_id(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        # A purse for a controller NOT in this deploy.
        write_purse(
            src, "range_inventory_ladder_ctrl_z.purse.json", valid_purse_payload("ctrl_z")
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())

        notes = [n for n in plan.orphan_notes if n["name"] == "range_inventory_ladder_ctrl_z.purse.json"]
        assert len(notes) == 1 and notes[0]["category"] == "orphan_purse"
        # A bogus "ctrl_z.purse" id was NOT mined into decisions.
        assert "ctrl_z.purse" not in plan.decisions
        assert "range_inventory_ladder_ctrl_z.purse.json" not in {
            it.src.name for it in plan.files_to_copy
        }

    def test_copied_controller_purse_is_not_an_orphan(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        write_purse(
            src, "range_inventory_ladder_ctrl_a.purse.json", valid_purse_payload("ctrl_a")
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())
        # The copied controller's purse is handled, so it is NOT flagged orphan.
        assert plan.orphan_notes == []


# ===========================================================================
# 8.  Regression — a non-ladder controller triggers no purse machinery
# ===========================================================================

class TestNonLadderRegression:
    def test_non_ladder_no_purse_activity(self, tmp_path):
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="pmm_1", controller_name="pmm_simple")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {}
        assert plan.files_to_copy == []
        assert plan.purse_decisions == []
        assert plan.orphan_notes == []
        assert plan.structured_warnings == []


# ===========================================================================
# 9.  Preview parity (§5 dry-run) — the operator sees it BEFORE deploying
# ===========================================================================

SRC_NAME = "PURSE_LADDER-20260710-101010"
NEW_NAME = "PURSE_LADDER-20260714-121212"
CID = "purse_xmr"
CFILE = "purse_xmr.yml"
LEDGER = f"range_inventory_ladder_{CID}.json"
PURSE = f"range_inventory_ladder_{CID}.purse.json"
SCRIPT_CONFIG = f"{NEW_NAME}.yml"
IMAGE = "hummingbot/hummingbot:v2.9"
CONFIG_PASSWORD = "test-password"

TEMPLATE_CFG = {
    "controller_type": "market_making",
    "controller_name": "range_inventory_ladder",
    "id": CID,
    "connector_name": "kraken",
    "trading_pair": "XMR-USDT",
}
LEDGER_BYTES = json.dumps(valid_ledger_payload(CID, connector_name="kraken")).encode("utf-8")
PURSE_BYTES = json.dumps(valid_purse_payload(CID)).encode("utf-8")
OWNER_BYTES = json.dumps({"controller_id": CID, "pid": 7}).encode("utf-8")

_RETIREMENT_TS = "2026-07-10T12:00:00+00:00"
_VERIFIED_EVIDENCE_JSON = json.dumps({
    **{k: _RETIREMENT_TS for k in REQUIRED_RETIREMENT_EVIDENCE},
    "skip_order_cancellation": False,
    "cancellation_requested_at": _RETIREMENT_TS,
})


def _build_bots_tree(tmp_path, monkeypatch, *, with_ledger=True, with_purse=False,
                     ledger_overrides=None, with_junk=False):
    monkeypatch.chdir(tmp_path)
    bots = tmp_path / "bots"

    creds = bots / "credentials" / "master_account"
    creds.mkdir(parents=True)
    (creds / "conf_client.yml").write_text(
        yaml.safe_dump({"db_mode": {"db_engine": "postgres+asyncpg"}}), encoding="utf-8"
    )
    (creds / "connectors").mkdir()

    controllers = bots / "conf" / "controllers"
    controllers.mkdir(parents=True)
    (controllers / CFILE).write_text(yaml.safe_dump(TEMPLATE_CFG), encoding="utf-8")

    scripts = bots / "conf" / "scripts"
    scripts.mkdir(parents=True)
    (scripts / SCRIPT_CONFIG).write_text(
        yaml.safe_dump({"script_file_name": "v2_with_controllers.py",
                        "controllers_config": [CFILE]}),
        encoding="utf-8",
    )

    src = bots / "instances" / SRC_NAME / "data"
    src.mkdir(parents=True)
    if with_ledger:
        payload = valid_ledger_payload(CID, connector_name="kraken")
        if ledger_overrides:
            payload.update(ledger_overrides)
        (src / LEDGER).write_bytes(json.dumps(payload).encode("utf-8"))
        (src / f"{LEDGER}.owner").write_bytes(OWNER_BYTES)
    if with_purse:
        (src / PURSE).write_bytes(PURSE_BYTES)
    if with_junk:
        (src / "leftover.tmp").write_text("junk", encoding="utf-8")
    return bots


def make_docker_client():
    client = MagicMock()
    client.containers.get.side_effect = NotFound("no such container")
    return client


def make_deployment(**overrides):
    kwargs = dict(
        instance_name=NEW_NAME,
        credentials_profile="master_account",
        controllers_config=[CFILE],
        script_config=SCRIPT_CONFIG,
        image=IMAGE,
        resume_mode="explicit",
        resume_from=SRC_NAME,
        resume_accept_ungraceful=True,
    )
    kwargs.update(overrides)
    return V2ControllerDeployment(**kwargs)


def graceful_repo(*names):
    repo = MagicMock()
    repo.get_bot_runs = AsyncMock(
        return_value=[
            SimpleNamespace(
                instance_name=n,
                run_status="STOPPED",
                stopped_at=datetime(2026, 7, 10, 12, 0, 0),
                retirement_status="VERIFIED",
                retirement_evidence=_VERIFIED_EVIDENCE_JSON,
            )
            for n in names
        ]
    )
    return repo


class TestPreviewParity:
    @pytest.mark.asyncio
    async def test_preview_surfaces_bootstrap_pending(self, tmp_path, monkeypatch):
        bots = _build_bots_tree(tmp_path, monkeypatch, with_ledger=True, with_purse=False)

        result = await preview_resume(
            deployment=make_deployment(),
            bots_path=bots,
            docker_client=make_docker_client(),
            bot_run_repo=graceful_repo(SRC_NAME),
        )

        assert result["would_succeed"] is True
        assert result["purse"] == [
            {
                "controller_id": CID,
                "kind": "purse",
                "decision": "bootstrap_pending",
                "purse_name": PURSE,
            }
        ]
        codes = [w["code"] for w in result["warnings"]]
        assert "PURSE_BOOTSTRAP_PENDING" in codes

    @pytest.mark.asyncio
    async def test_preview_surfaces_fresh_seed(self, tmp_path, monkeypatch):
        # No ledger in the source -> the controller fresh-seeds; F12 says the
        # operator must see that on the PREVIEW response, not just the deploy log.
        bots = _build_bots_tree(tmp_path, monkeypatch, with_ledger=False)

        result = await preview_resume(
            deployment=make_deployment(),
            bots_path=bots,
            docker_client=make_docker_client(),
            bot_run_repo=graceful_repo(SRC_NAME),
        )

        codes = [w["code"] for w in result["warnings"]]
        assert "RESUME_FRESH_SEED" in codes  # would FAIL on prose-only _warn

    @pytest.mark.asyncio
    async def test_preview_marker_missing_purse_aborts(self, tmp_path, monkeypatch):
        bots = _build_bots_tree(
            tmp_path, monkeypatch, with_ledger=True, with_purse=False,
            ledger_overrides={"purse_initialized": True},
        )
        with pytest.raises(ResumeError) as exc:
            await preview_resume(
                deployment=make_deployment(),
                bots_path=bots,
                docker_client=make_docker_client(),
                bot_run_repo=graceful_repo(SRC_NAME),
            )
        assert exc.value.reason is ResumeAbortReason.PURSE_MISSING


# ===========================================================================
# 10. End-to-end deploy — purse lands byte-identical + manifest carries it
# ===========================================================================

@pytest.fixture
def patched_security(monkeypatch, tmp_path):
    from config import settings

    monkeypatch.setattr(settings.security, "config_password", CONFIG_PASSWORD)
    monkeypatch.setattr("services.docker_service.ensure_gateway_certs", MagicMock())
    monkeypatch.setattr(
        "services.docker_service.gateway_certs_dir",
        MagicMock(return_value=str(tmp_path / "certs")),
    )


def make_service(client):
    service = DockerService.__new__(DockerService)
    service.SOURCE_PATH = os.getcwd()
    service.db_manager = None
    service._pull_status = {}
    service._cleanup_thread = None
    service.client = client
    return service


def make_run_docker_client(on_run=None):
    client = MagicMock()
    container = MagicMock()
    container.status = "exited"
    client.containers.get.return_value = container
    return with_vpn(client, on_create=on_run)


def read_manifest(bots, name=NEW_NAME):
    return json.loads(
        (bots / "instances" / name / "data" / "resume.manifest.json").read_text(encoding="utf-8")
    )


class TestE2EPurseDeploy:
    @pytest.mark.asyncio
    async def test_purse_lands_byte_identical_and_manifested(self, tmp_path, monkeypatch, patched_security):
        bots = _build_bots_tree(tmp_path, monkeypatch, with_ledger=True, with_purse=True)
        new_data = bots / "instances" / NEW_NAME / "data"
        captured = {}

        def on_run(*args, **kwargs):
            captured["purse"] = (new_data / PURSE).read_bytes() if (new_data / PURSE).exists() else None
            captured["ledger"] = (new_data / LEDGER).read_bytes() if (new_data / LEDGER).exists() else None
            return MagicMock()

        service = make_service(make_run_docker_client(on_run=on_run))
        response = await service.create_hummingbot_instance(make_deployment())

        assert response["success"] is True
        # The purse was on disk, byte-identical, at the instant of launch.
        assert captured["purse"] == PURSE_BYTES
        assert captured["ledger"] == LEDGER_BYTES

        manifest = read_manifest(bots)
        assert manifest["purse"] == [
            {
                "controller_id": CID,
                "kind": "purse",
                "decision": "copied",
                "purse_name": PURSE,
                "sha256": hashlib.sha256(PURSE_BYTES).hexdigest(),
            }
        ]
        by_name = {f["name"]: f for f in manifest["files"]}
        assert PURSE in by_name
        assert by_name[PURSE]["sha256"] == hashlib.sha256(PURSE_BYTES).hexdigest()
        # A copied controller's purse is handled, so it is never flagged orphan.
        assert PURSE not in {n["name"] for n in manifest["orphans"]}

    @pytest.mark.asyncio
    async def test_bootstrap_pending_rides_the_deploy_response(self, tmp_path, monkeypatch, patched_security):
        bots = _build_bots_tree(tmp_path, monkeypatch, with_ledger=True, with_purse=False)
        service = make_service(make_run_docker_client())

        response = await service.create_hummingbot_instance(make_deployment())

        assert response["success"] is True
        codes = [w["code"] for w in response.get("resume_warnings", [])]
        assert "PURSE_BOOTSTRAP_PENDING" in codes
        manifest = read_manifest(bots)
        assert manifest["purse"][0]["decision"] == "bootstrap_pending"

    @pytest.mark.asyncio
    async def test_marker_missing_purse_aborts_deploy(self, tmp_path, monkeypatch, patched_security):
        bots = _build_bots_tree(
            tmp_path, monkeypatch, with_ledger=True, with_purse=False,
            ledger_overrides={"purse_initialized": True},
        )
        client = make_run_docker_client()
        service = make_service(client)

        with pytest.raises(ResumeError) as exc:
            await service.create_hummingbot_instance(make_deployment())
        assert exc.value.reason is ResumeAbortReason.PURSE_MISSING
        # Fail-closed: no container ever started.
        client.containers.create.assert_not_called()


# ===========================================================================
# 11. API-3.3 — the journal in the source, in the copy and at the retirement
# ===========================================================================

def sha256_of(content):
    return hashlib.sha256(content).hexdigest()


# The same sequence and the same records, but another total in one of them.
OTHER_PURSE_BYTES = json.dumps(
    valid_purse_payload(CID, records=[opening_epoch_record(owned_quote="999")])
).encode("utf-8")


def archived_with(sha256, name=PURSE):
    return {"archive": {"files": 3, "bytes": 1, "sha256": {f"data/{name}": sha256}}}


def harvested_with(sha256, controller_id=CID, **changes):
    """What the harvest of an older build stored. The present one also gives the ``purse_name``."""
    return {"purse_snapshots": [{"controller_id": controller_id, "decision": "harvested", "sha256": sha256, **changes}]}


def harvested_by_name_with(sha256):
    return harvested_with(sha256, purse_name=PURSE)


def repo_with_evidence(**evidence):
    repo = graceful_repo(SRC_NAME)
    repo.get_bot_runs.return_value[0].retirement_evidence = json.dumps({**json.loads(_VERIFIED_EVIDENCE_JSON), **evidence})
    return repo


async def preview(bots, repo, **deployment):
    return await preview_resume(
        deployment=make_deployment(**deployment), bots_path=bots, docker_client=make_docker_client(), bot_run_repo=repo)


async def deploy(client, repo):
    """A deployment that finds the run of the source in the database."""
    @asynccontextmanager
    async def session():
        yield MagicMock()

    service = make_service(client)
    service.db_manager = MagicMock(get_session_context=session)
    with patch("database.BotRunRepository", return_value=repo):
        return await service.create_hummingbot_instance(make_deployment())


class TestJournalOfTheRetirement:
    @pytest.mark.asyncio
    async def test_the_archive_of_a_retired_bot_is_resumed_until_its_journal_changes(self, tmp_path, monkeypatch):
        """The hash that the real archiver returns, as the retirement stores it."""
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)
        archive = BotArchiver().archive_locally(SRC_NAME, str(bots / "instances" / SRC_NAME))
        repo = repo_with_evidence(archive=archive)
        request = dict(resume_from_archive=True, resume_accept_ungraceful=False)

        result = await preview(bots, repo, **request)

        assert result["purse"] == [{
            "controller_id": CID, "kind": "purse", "decision": "copied", "purse_name": PURSE,
            "sha256": sha256_of(PURSE_BYTES), "retired_sha256": sha256_of(PURSE_BYTES)}]

        (bots / "archived" / SRC_NAME / "data" / PURSE).write_bytes(OTHER_PURSE_BYTES)
        with pytest.raises(ResumeError) as exc:
            await preview(bots, repo, **request)
        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED

    @pytest.mark.parametrize("stored", [archived_with, harvested_with, harvested_by_name_with])
    @pytest.mark.asyncio
    async def test_another_journal_than_at_the_retirement_is_refused(
            self, tmp_path, monkeypatch, patched_security, stored):
        """Also when the caller accepts an ungraceful source, as these requests do."""
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)
        repo = repo_with_evidence(**stored(sha256_of(OTHER_PURSE_BYTES)))
        client = make_run_docker_client()

        with pytest.raises(ResumeError) as of_the_preview:
            await preview(bots, repo)
        with pytest.raises(ResumeError) as of_the_deployment:
            await deploy(client, repo)

        for exc in (of_the_preview, of_the_deployment):
            assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
            assert PURSE in exc.value.message
        client.containers.create.assert_not_called()
        assert (bots / "instances" / SRC_NAME / "data" / PURSE).read_bytes() == PURSE_BYTES

    @pytest.mark.parametrize("evidence", [
        pytest.param(harvested_with(sha256_of(OTHER_PURSE_BYTES), controller_id="another"), id="another controller"),
        pytest.param({"purse_snapshots": [{"controller_id": CID, "decision": "io_error", "reason": "locked"}]},
                     id="the harvest could not read it"),
        pytest.param({**harvested_with(sha256_of(OTHER_PURSE_BYTES)), "earlier_exit": {}}, id="the bot ran after the harvest"),
        pytest.param(archived_with(sha256_of(OTHER_PURSE_BYTES), name="another.purse.json"), id="another file"),
        pytest.param(harvested_with(sha256_of(OTHER_PURSE_BYTES), purse_name="another.purse.json"),
                     id="another file of the same controller"),
    ])
    @pytest.mark.asyncio
    async def test_a_hash_that_is_not_of_this_journal_is_not_compared(self, tmp_path, monkeypatch, evidence):
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)

        result = await preview(bots, repo_with_evidence(**evidence))

        assert result["purse"][0]["decision"] == "copied"
        assert "retired_sha256" not in result["purse"][0]

    @pytest.mark.parametrize("harvested", [harvested_with, harvested_by_name_with])
    @pytest.mark.asyncio
    async def test_an_archive_and_a_harvest_that_differ_refuse_the_resume(self, tmp_path, monkeypatch, harvested):
        """The journal changed between the two, and nobody can say which is right."""
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)
        repo = repo_with_evidence(**archived_with(sha256_of(PURSE_BYTES)), **harvested(sha256_of(OTHER_PURSE_BYTES)))

        for journal in (PURSE_BYTES, OTHER_PURSE_BYTES):
            (bots / "instances" / SRC_NAME / "data" / PURSE).write_bytes(journal)
            with pytest.raises(ResumeError) as exc:
                await preview(bots, repo)
            assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
            assert PURSE in exc.value.message

    @pytest.mark.parametrize("stored", [archived_with, harvested_with, harvested_by_name_with])
    @pytest.mark.asyncio
    async def test_a_journal_that_is_gone_since_the_retirement_is_missing(self, tmp_path, monkeypatch, stored):
        """The state file does not declare one here, so only the retirement knows of it."""
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=False)

        with pytest.raises(ResumeError) as exc:
            await preview(bots, repo_with_evidence(**stored(sha256_of(PURSE_BYTES))))

        assert exc.value.reason is ResumeAbortReason.PURSE_MISSING
        assert PURSE in exc.value.message

    def test_the_journal_of_a_state_file_in_a_subfolder_is_compared(self, tmp_path):
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        write_ledger(src, "sub/x.json", owner_id="ctrl_a")
        purse = write_purse(src, "sub/x.purse.json")
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="sub/x.json")

        def plan(sha256):
            return compute_copy_plan(
                new, src, make_dep(), retirement_evidence=archived_with(sha256, name="sub/x.purse.json"))

        assert plan(sha256_of(purse)).purse_decisions[0]["retired_sha256"] == sha256_of(purse)
        with pytest.raises(ResumeError) as exc:
            plan(sha256_of(OTHER_PURSE_BYTES))
        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED

    @pytest.mark.asyncio
    async def test_a_copy_that_differs_from_the_source_starts_no_bot(self, tmp_path, monkeypatch, patched_security):
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)
        client = make_run_docker_client()
        copy2 = shutil.copy2

        def copy_another(src, dst, **kwargs):
            copy2(src, dst, **kwargs)
            if Path(dst).name == PURSE:
                Path(dst).write_bytes(OTHER_PURSE_BYTES)

        with patch("services.resume_service.shutil.copy2", side_effect=copy_another):
            with pytest.raises(ResumeError) as exc:
                await make_service(client).create_hummingbot_instance(make_deployment())

        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert PURSE in exc.value.message
        client.containers.create.assert_not_called()
        assert not (bots / "instances" / NEW_NAME).exists()

    @pytest.mark.asyncio
    async def test_it_is_compared_however_many_runs_came_later(self, tmp_path, monkeypatch):
        bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)
        evidence = {**json.loads(_VERIFIED_EVIDENCE_JSON), **archived_with(sha256_of(OTHER_PURSE_BYTES))}

        def run(name, day, **fields):
            return BotRun(bot_name=name, instance_name=name, deployed_at=datetime(2026, 7, day), strategy_type="controller",
                          strategy_name="v2_with_controllers", account_name="master_account", **fields)

        db = RealSqliteDBManager()
        async with db.get_session_context() as session:
            session.add(run(SRC_NAME, 10, run_status="STOPPED", stopped_at=datetime(2026, 7, 10, 12),
                            retirement_status="VERIFIED", retirement_evidence=json.dumps(evidence)))
            for number in range(1000):
                session.add(run(f"another-{number}", 11))

        with pytest.raises(ResumeError) as exc:
            await preview_resume(deployment=make_deployment(), bots_path=bots, docker_client=make_docker_client(), db_manager=db)

        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED


class TestTwoJournalsOfOneId:
    """Two controllers of a bot can share an id when each has a state file of its own."""

    @pytest.fixture
    def two(self, tmp_path):
        """The source, the new instance and the two journals in the source."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        for name in ("a", "b"):
            write_ledger(src, f"{name}.json", owner_id="ctrl_a")
            write_purse(src, f"{name}.purse.json", valid_purse_payload("ctrl_a", records=[opening_epoch_record(note=name)]))
            for instance in (src.instance_dir, new):
                write_controller(instance, f"{name}.yml", controller_id="ctrl_a", state_file_name=f"{name}.json")
        return src, new, [src.data_dir / "a.purse.json", src.data_dir / "b.purse.json"]

    @staticmethod
    def evidence(journals, by_name):
        return {"purse_snapshots": [
            {"controller_id": "ctrl_a", "decision": "harvested", "sha256": sha256_of(journal.read_bytes()),
             **({"purse_name": journal.name} if by_name else {})} for journal in journals]}

    @pytest.mark.parametrize("by_name", [True, False], ids=["the present build", "an older build"])
    def test_each_is_compared_with_the_harvest(self, two, by_name):
        src, new, journals = two
        evidence = self.evidence(journals, by_name)

        plan = compute_copy_plan(new, src, make_dep(), retirement_evidence=evidence)
        assert [decision["retired_sha256"] for decision in plan.purse_decisions] == [
            sha256_of(journal.read_bytes()) for journal in journals]

        write_purse(src, "b.purse.json", valid_purse_payload("ctrl_a", records=[opening_epoch_record(owned_quote="999")]))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(), retirement_evidence=evidence)
        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert "b.purse.json" in exc.value.message

    @pytest.mark.parametrize("by_name", [True, False], ids=["the present build", "an older build"])
    @pytest.mark.parametrize("deployed", [("a", "b"), ("b",)], ids=["both go over", "only the overwritten one"])
    def test_the_journal_of_the_other_one_is_refused(self, two, by_name, deployed):
        """Both files have a hash that was recorded then, but the journal of the second controller is gone."""
        src, new, journals = two
        evidence = self.evidence(journals, by_name)
        journals[1].write_bytes(journals[0].read_bytes())
        if "a" not in deployed:
            (new / "conf" / "controllers" / "a.yml").unlink()

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(), retirement_evidence=evidence)

        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert "b.purse.json" in exc.value.message

    @pytest.mark.parametrize("unread", [
        [{"controller_id": "ctrl_a", "decision": "io_error", "reason": "locked"}], []], ids=["could not be read", "not stored"])
    def test_the_hash_of_one_counts_when_an_older_build_has_none_of_the_other_one(self, two, unread):
        """Which of the two it belongs to is not known, but one of them has to have it."""
        src, new, journals = two
        evidence = self.evidence(journals[:1], by_name=False)
        evidence["purse_snapshots"] += unread
        recorded = sha256_of(journals[0].read_bytes())

        plan = compute_copy_plan(new, src, make_dep(), retirement_evidence=evidence)
        assert [decision["decision"] for decision in plan.purse_decisions] == ["copied", "copied"]
        assert [decision.get("retired_sha256") for decision in plan.purse_decisions] == [recorded, None]

        write_purse(src, "a.purse.json", valid_purse_payload("ctrl_a", records=[opening_epoch_record(owned_quote="999")]))
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(), retirement_evidence=evidence)
        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert "a.purse.json" in exc.value.message
        assert recorded in exc.value.message

    @pytest.mark.parametrize("by_name", [True, False], ids=["the present build", "an older build"])
    def test_one_that_is_gone_since_the_retirement_is_missing(self, two, by_name):
        src, new, journals = two
        evidence = self.evidence(journals, by_name)
        journals[1].unlink()

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(), retirement_evidence=evidence)

        assert exc.value.reason is ResumeAbortReason.PURSE_MISSING
        assert "b.purse.json" in exc.value.message

    @pytest.mark.parametrize("by_name", [True, False], ids=["the present build", "an older build"])
    def test_a_controller_that_is_new_in_this_deployment_misses_no_journal(self, two, by_name):
        """The old bot had only the first one. The hash of that journal says nothing about the second."""
        src, new, journals = two
        for path in (journals[1], src.data_dir / "b.json", src.data_dir / "b.json.owner",
                     src.instance_dir / "conf" / "controllers" / "b.yml"):
            path.unlink()

        plan = compute_copy_plan(new, src, make_dep(), retirement_evidence=self.evidence(journals[:1], by_name))

        assert [(decision["purse_name"], decision["decision"]) for decision in plan.purse_decisions] == [
            ("a.purse.json", "copied"), ("b.purse.json", "bootstrap_pending")]

    @pytest.mark.parametrize("by_name", [True, False], ids=["the present build", "an older build"])
    def test_the_hash_of_one_does_not_make_the_other_one_missing(self, two, by_name):
        """The second controller never had a journal."""
        src, new, journals = two
        journals[1].unlink()

        plan = compute_copy_plan(new, src, make_dep(), retirement_evidence=self.evidence(journals[:1], by_name))

        assert [decision["decision"] for decision in plan.purse_decisions] == ["copied", "bootstrap_pending"]


class TestJournalInAnExtraPath:
    """A controller that is said to start fresh uses the journal next to its state file, also one that an extra path brought."""

    @staticmethod
    def planned(tmp_path, extra_path, evidence=None):
        """The source, the new instance and what gives the plan."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        write_purse(src, "sub/x.purse.json")
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="sub/x.json")
        return src, new, lambda: compute_copy_plan(
            new, src, make_dep([extra_path]), flagged_config_names=set(), retirement_evidence=evidence)

    @pytest.mark.parametrize("extra_path", ["sub/x.purse.json", "sub"])
    @pytest.mark.parametrize("stored", [
        lambda sha256: archived_with(sha256, name="sub/x.purse.json"),
        lambda sha256: harvested_with(sha256, controller_id="ctrl_a"),
    ], ids=["archived", "harvested by an older build"])
    def test_it_is_compared_with_the_retirement(self, tmp_path, extra_path, stored):
        sha256 = sha256_of(json.dumps(valid_purse_payload()).encode("utf-8"))
        src, new, plan = self.planned(tmp_path, extra_path, stored(sha256))

        [warning] = [w for w in plan().structured_warnings if w["code"] == "PURSE_IN_EXTRA_PATH"]
        assert (warning["controller_id"], warning["purse_name"], warning["sha256"]) == ("ctrl_a", "sub/x.purse.json", sha256)
        _execute_copy_plan(plan(), new / "data")
        assert sha256_of((new / "data" / "sub" / "x.purse.json").read_bytes()) == sha256

        write_purse(src, "sub/x.purse.json", valid_purse_payload(records=[opening_epoch_record(owned_quote="999")]))
        with pytest.raises(ResumeError) as exc:
            plan()
        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert "x.purse.json" in exc.value.message

    @pytest.mark.parametrize("extra_path", ["sub/x.purse.json", "sub"])
    @pytest.mark.parametrize("now", [{"payload": valid_purse_payload("ctrl_b")}, {"raw": "{"}],
                             ids=["the one of another controller", "nothing that can be read"])
    def test_whose_it_was_is_known_from_the_old_bot_and_not_from_the_journal(self, tmp_path, extra_path, now):
        """An older build stored the hash for the id only. The controller is not deployed again."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        recorded = sha256_of(write_purse(src, "sub/x.purse.json"))
        write_controller(src.instance_dir, "old.yml", controller_id="ctrl_a", state_file_name="sub/x.json")
        write_controller(new, "c.yml", controller_id="ctrl_b")

        def plan():
            return compute_copy_plan(
                new, src, make_dep([extra_path]), retirement_evidence=harvested_with(recorded, controller_id="ctrl_a"))

        assert plan().purse_sha256 == {new / "data" / "sub" / "x.purse.json": recorded}

        write_purse(src, "sub/x.purse.json", **now)
        with pytest.raises(ResumeError) as exc:
            plan()
        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert "x.purse.json" in exc.value.message
        assert recorded in exc.value.message

    def test_it_is_refused_when_nobody_can_say_whose_it_was(self, tmp_path):
        """Only when there is a hash that was stored for an id only."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        recorded = sha256_of(write_purse(src, "x.purse.json"))
        write_controller(src.instance_dir, "old.yml", controller_id="ctrl_a", state_file_name="x.json")
        (src.instance_dir / "conf" / "controllers" / "old.yml").write_text("id: [", encoding="utf-8")
        write_controller(new, "c.yml", controller_id="ctrl_b")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(["x.purse.json"]),
                              retirement_evidence=harvested_with(recorded, controller_id="ctrl_a"))
        assert exc.value.reason is ResumeAbortReason.COPY_IO_ERROR
        assert "old.yml" in exc.value.message

        plan = compute_copy_plan(new, src, make_dep(["x.purse.json"]),
                                 retirement_evidence=archived_with(recorded, name="x.purse.json"))
        assert plan.purse_sha256 == {new / "data" / "x.purse.json": recorded}

    @pytest.mark.parametrize("extra_path", ["sub/x.purse.json", "sub"])
    def test_a_copy_that_is_not_the_one_that_was_checked_is_refused(self, tmp_path, extra_path):
        src, new, plan = self.planned(tmp_path, extra_path)
        checked = plan()
        write_purse(src, "sub/x.purse.json", raw=OTHER_PURSE_BYTES)

        with pytest.raises(ResumeError) as exc:
            _execute_copy_plan(checked, new / "data")

        assert exc.value.reason is ResumeAbortReason.PURSE_CHANGED
        assert "x.purse.json" in exc.value.message

    def test_the_journal_of_a_controller_that_is_resumed_is_not_reported(self, tmp_path):
        src, new = make_source(tmp_path), new_instance(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        write_purse(src, "range_inventory_ladder_ctrl_a.purse.json")
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep(["range_inventory_ladder_ctrl_a.purse.json"]))

        assert plan.structured_warnings == []

    def test_one_that_the_engine_would_not_take_is_refused(self, tmp_path):
        """The retirement recorded it as it is, but the controller that finds it trades another pair now."""
        sha256 = sha256_of(json.dumps(valid_purse_payload(trading_pair="ETH-USDT")).encode("utf-8"))
        src, _new, plan = self.planned(tmp_path, "sub", archived_with(sha256, name="sub/x.purse.json"))
        write_purse(src, "sub/x.purse.json", valid_purse_payload(trading_pair="ETH-USDT"))

        with pytest.raises(ResumeError) as exc:
            plan()

        assert exc.value.reason is ResumeAbortReason.PURSE_INVALID


class TestStateFileInAnExtraPath:
    """A controller without the flag starts fresh, unless an extra path puts a state file where it looks for one."""

    @pytest.fixture
    def not_flagged(self, tmp_path):
        """The source, the new instance and what gives the plan for some extra paths."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        (src.data_dir / "sub" / "other.bin").write_bytes(b"other")
        write_ledger(src, "sub/x.json", owner_id="ctrl_a", ledger_overrides={"purse_initialized": True})
        write_purse(src, "sub/x.purse.json")
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="sub/x.json")
        evidence = archived_with(sha256_of((src.data_dir / "sub" / "x.purse.json").read_bytes()), name="sub/x.purse.json")
        return src, new, lambda extra_path: compute_copy_plan(
            new, src, make_dep([extra_path]), flagged_config_names=set(), retirement_evidence=evidence)

    @pytest.mark.parametrize("extra_path", ["sub", "sub/x.json"])
    def test_it_goes_over_as_the_one_of_a_controller_that_is_resumed(self, not_flagged, extra_path):
        """With its sidecar and its journal, whatever the extra path names, and the answer says so."""
        src, new, plan = not_flagged

        planned = plan(extra_path)
        _execute_copy_plan(planned, new / "data")

        assert planned.decisions == {"ctrl_a": "copied"}
        assert planned.purse_decisions[0]["retired_sha256"] == planned.purse_decisions[0]["sha256"]
        codes = [warning["code"] for warning in planned.structured_warnings]
        assert "RESUMED_BY_EXTRA_PATH" in codes
        assert "RESUME_SKIPPED_NOT_FLAGGED" not in codes
        for name in ("x.json", "x.json.owner", "x.purse.json"):
            assert (new / "data" / "sub" / name).read_bytes() == (src.data_dir / "sub" / name).read_bytes()

    @pytest.mark.parametrize("extra_path", ["sub", "sub/x.json"])
    @pytest.mark.parametrize("fault, reason", [
        ("another pair", ResumeAbortReason.LEDGER_INVALID),
        ("another owner", ResumeAbortReason.OWNER_MISMATCH),
        ("no journal", ResumeAbortReason.PURSE_MISSING),
        ("another journal", ResumeAbortReason.PURSE_CHANGED),
    ])
    def test_it_is_refused_for_the_same_reasons(self, not_flagged, extra_path, fault, reason):
        src, new, plan = not_flagged
        if fault == "another pair":
            write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="sub/x.json", trading_pair="ETH-USDT")
        elif fault == "another owner":
            write_ledger(src, "sub/x.json", owner_id="ctrl_b")
        elif fault == "no journal":
            (src.data_dir / "sub" / "x.purse.json").unlink()
        else:
            write_purse(src, "sub/x.purse.json", valid_purse_payload(records=[opening_epoch_record(owned_quote="999")]))

        with pytest.raises(ResumeError) as exc:
            plan(extra_path)

        assert exc.value.reason is reason

    @pytest.mark.parametrize("extra_path", ["sub", "sub/x.json"])
    @pytest.mark.parametrize("unreadable", ["c.yml", "controllers"], ids=["the file", "its folder"])
    def test_a_controller_file_that_cannot_be_read_once_refuses_the_resume(
            self, not_flagged, monkeypatch, extra_path, unreadable):
        """The controller trades another pair now. Passed over, nobody would compare it with the state file that it finds."""
        _src, new, plan = not_flagged
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="sub/x.json", trading_pair="ETH-USDT")
        failures = [PermissionError("locked for a moment")]

        def fails_once(function):
            def read(path, *args, **kwargs):
                if path.name == unreadable and failures:
                    raise failures.pop()
                return function(path, *args, **kwargs)
            return read

        monkeypatch.setattr(Path, "open", fails_once(Path.open))
        monkeypatch.setattr(Path, "iterdir", fails_once(Path.iterdir))
        with pytest.raises(ResumeError) as exc:
            plan(extra_path)

        assert failures == []
        assert exc.value.reason is ResumeAbortReason.CONTROLLER_ID_INVALID
        assert unreadable in exc.value.message

    def test_a_file_that_goes_over_is_not_said_to_stay_behind(self, tmp_path):
        src, new = make_source(tmp_path), new_instance(tmp_path)
        names = ["range_inventory_ladder_ctrl_a.json", "range_inventory_ladder_ctrl_a.purse.json", "mystery.json"]
        write_ledger(src, names[0])
        write_purse(src, names[1])
        (src.data_dir / names[2]).write_text("{}", encoding="utf-8")
        write_controller(new, "c.yml", controller_id="ctrl_b")

        without = compute_copy_plan(new, src, make_dep())
        assert {note["name"] for note in without.orphan_notes} == set(names[1:])
        assert without.decisions == {"ctrl_a": "skipped", "ctrl_b": "fresh_seed"}

        plan = compute_copy_plan(new, src, make_dep(names))
        assert plan.orphan_notes == []
        assert plan.decisions == {"ctrl_b": "fresh_seed"}
        assert [item.dst.name for item in plan.files_to_copy] == names
        assert "PURSE_IN_EXTRA_PATH" in [warning["code"] for warning in plan.structured_warnings]

    def test_one_that_stays_behind_is_not_checked(self, not_flagged):
        src, _new, plan = not_flagged
        (src.data_dir / "sub" / "x.json").write_text("{", encoding="utf-8")

        planned = plan("sub/other.bin")

        assert planned.decisions == {"ctrl_a": "skipped_not_flagged"}
        assert [item.src.name for item in planned.files_to_copy] == ["other.bin"]


# ===========================================================================
# 12. API-3.3 — an order that the old bot left open
# ===========================================================================

ORDER = {"connector": "kraken", "order_id": "HBOT-1", "executor_id": "executor-1", "filled_base": "0.5", "filled_quote": "75",
         "trade_ids": ["trade-1"], "booked_base": "0.25", "booked_quote": "37.5", "booked_fees": "0.1"}


def orders_left_open(warnings):
    return [warning for warning in warnings if warning["code"] == "ORDER_LEFT_OPEN"]


class TestOrderLeftOpen:
    @pytest.mark.asyncio
    async def test_it_is_shown_with_its_pair_and_amounts_and_blocks_nothing(self, tmp_path, monkeypatch, patched_security):
        bots = _build_bots_tree(tmp_path, monkeypatch, ledger_overrides={"unresolved_orders": [ORDER]})

        result = await preview(bots, graceful_repo(SRC_NAME))
        response = await make_service(make_run_docker_client()).create_hummingbot_instance(make_deployment())

        assert result["would_succeed"] is True
        assert result["decisions"] == {CID: "copied"}
        assert response["success"] is True
        for warnings in (result["warnings"], response["resume_warnings"], read_manifest(bots)["warnings"]):
            [warning] = orders_left_open(warnings)
            assert (warning["controller_id"], warning["ledger_name"]) == (CID, LEDGER)
            assert (warning["trading_pair"], warning["order"]) == ("XMR-USDT", ORDER)
            for part in ("HBOT-1", "kraken", "XMR-USDT", "filled_base 0.5", "filled_quote 75", "booked_base 0.25",
                         "booked_quote 37.5", "booked_fees 0.1"):
                assert part in warning["message"]

    @pytest.mark.parametrize("orders, shown", [
        ([{"order_id": "HBOT-1", "filled_base": float("nan")}], {"order_id": "HBOT-1", "filled_base": "NaN"}),
        ([5], 5),
        ("text", "text"),
    ])
    @pytest.mark.asyncio
    async def test_an_entry_of_another_form_is_shown_as_it_is(self, tmp_path, monkeypatch, orders, shown):
        """The engine loads such a file. An amount that is not there is not shown as zero."""
        bots = _build_bots_tree(tmp_path, monkeypatch, ledger_overrides={"unresolved_orders": orders})

        result = await preview(bots, graceful_repo(SRC_NAME))

        [warning] = orders_left_open(json.loads(json.dumps(result["warnings"], allow_nan=False)))  # as in the response
        assert warning["order"] == shown
        if isinstance(shown, dict):
            assert "filled_quote unknown" in warning["message"]

    @pytest.mark.parametrize("orders", [None, []])
    @pytest.mark.asyncio
    async def test_without_one_there_is_no_warning(self, tmp_path, monkeypatch, orders):
        bots = _build_bots_tree(tmp_path, monkeypatch, ledger_overrides={"unresolved_orders": orders})

        assert orders_left_open((await preview(bots, graceful_repo(SRC_NAME)))["warnings"]) == []

    @pytest.mark.parametrize("deployed, flagged", [("ctrl_a", set()), ("ctrl_b", None)], ids=["not flagged", "not deployed"])
    def test_it_is_shown_when_its_state_file_stays_behind(self, tmp_path, deployed, flagged):
        src, new = make_source(tmp_path), new_instance(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", ledger_overrides={"unresolved_orders": [ORDER]})
        write_controller(new, "c.yml", controller_id=deployed)

        plan = compute_copy_plan(new, src, make_dep(), flagged_config_names=flagged)

        [warning] = orders_left_open(plan.structured_warnings)
        assert (warning["controller_id"], warning["trading_pair"], warning["order"]) == ("ctrl_a", "XMR-USDT", ORDER)
        assert plan.files_to_copy == []

    @pytest.mark.parametrize("has_the_new_name_too, shown", [(False, [ORDER]), (True, [])])
    def test_it_is_shown_when_the_state_file_has_another_name_now(self, tmp_path, has_the_new_name_too, shown):
        """Without a file of the new name the controller starts fresh, and the old file is the last word of the old bot. With
        one, the file of the default name is older than that and says nothing about today."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", ledger_overrides={"unresolved_orders": [ORDER]})
        if has_the_new_name_too:
            write_ledger(src, "renamed.json", owner_id="ctrl_a")
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="renamed.json")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_a": "copied" if has_the_new_name_too else "fresh_seed"}
        assert [warning["order"] for warning in orders_left_open(plan.structured_warnings)] == shown

    @pytest.mark.parametrize("why", ["the stop is not verified", "the database was not closed"])
    @pytest.mark.asyncio
    async def test_a_refused_preview_shows_it_too(self, tmp_path, monkeypatch, why):
        """The stop of a bot that left an order open is never verified. So the first preview, which accepts nothing, is
        refused, and whoever decides about ``resume_accept_ungraceful`` has to see the order."""
        bots = _build_bots_tree(tmp_path, monkeypatch, ledger_overrides={"unresolved_orders": [ORDER]})
        repo = graceful_repo(SRC_NAME)
        if why == "the stop is not verified":
            repo.get_bot_runs.return_value[0].retirement_status = "UNVERIFIED"
        else:
            (bots / "credentials" / "master_account" / "conf_client.yml").write_text("{}", encoding="utf-8")
            (bots / "instances" / SRC_NAME / "data" / "trades.sqlite").write_bytes(b"db")
            (bots / "instances" / SRC_NAME / "data" / "trades.sqlite-wal").write_bytes(b"not in the database yet")

        with pytest.raises(ResumeError) as exc:
            await preview(bots, repo, resume_accept_ungraceful=False)

        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        [warning] = orders_left_open(exc.value.warnings)
        assert (warning["controller_id"], warning["trading_pair"], warning["order"]) == (CID, "XMR-USDT", ORDER)
        assert "filled_base 0.5" in warning["message"]

    def test_it_is_shown_when_only_the_old_controller_file_knows_the_state_file(self, tmp_path):
        """The controller is not deployed again, and its state file is in a folder."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        write_ledger(src, "sub/x.json", ledger_overrides={"unresolved_orders": [ORDER]})
        write_controller(src.instance_dir, "old.yml", controller_id="ctrl_a", state_file_name="sub/x.json")
        write_controller(new, "c.yml", controller_id="ctrl_b")

        [warning] = orders_left_open(compute_copy_plan(new, src, make_dep()).structured_warnings)

        assert (warning["controller_id"], warning["ledger_name"], warning["order"]) == ("ctrl_a", "sub/x.json", ORDER)

    def test_a_state_file_outside_of_the_source_is_not_read(self, tmp_path):
        """It can be the one of another bot. That it was not looked at is said."""
        src, new, other = make_source(tmp_path), new_instance(tmp_path), make_source(tmp_path, "OTHER")
        write_ledger(other, "x.json", ledger_overrides={"unresolved_orders": [ORDER]})
        link_dir_out_of_tree(src.data_dir / "sub", other.data_dir)
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="sub/x.json")

        plan = compute_copy_plan(new, src, make_dep(), flagged_config_names=set())

        assert orders_left_open(plan.structured_warnings) == []
        [warning] = [w for w in plan.structured_warnings if w["code"] == "ORDERS_NOT_KNOWN"]
        assert (warning["controller_id"], warning["ledger_name"]) == ("ctrl_a", "sub/x.json")
        assert "HBOT-1" not in json.dumps(plan.structured_warnings)

    def test_a_sidecar_outside_of_the_source_is_not_read(self, tmp_path, monkeypatch):
        """It can be the one of another bot, and would give the order to a controller of that."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        write_ledger(src, "own.json", ledger_overrides={"unresolved_orders": [ORDER]})
        outside = tmp_path / "elsewhere.owner"
        outside.write_text(json.dumps({"controller_id": "somebody_else"}), encoding="utf-8")
        put_a_link_to_a_file(src.data_dir / "own.json.owner", outside, monkeypatch)
        write_controller(new, "c.yml", controller_id="ctrl_b")

        plan = compute_copy_plan(new, src, make_dep())

        assert "somebody_else" not in json.dumps([plan.structured_warnings, plan.decisions, plan.orphan_notes])
        [warning] = [w for w in plan.structured_warnings if w["code"] == "ORDERS_NOT_KNOWN"]
        assert "own.json.owner" in warning["message"]

    @pytest.mark.parametrize("unreadable", ["old.yml", "data"], ids=["a controller file of the old bot", "the folder"])
    def test_what_could_name_a_state_file_and_cannot_be_read_is_reported(self, tmp_path, monkeypatch, unreadable):
        """The order in it stays unseen then, so the answer must not look as if there were none."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        write_ledger(src, "sub/x.json", ledger_overrides={"unresolved_orders": [ORDER]})
        write_controller(src.instance_dir, "old.yml", controller_id="ctrl_a", state_file_name="sub/x.json")
        write_controller(new, "c.yml", controller_id="ctrl_b")
        path = src.data_dir if unreadable == "data" else src.instance_dir / "conf" / "controllers" / unreadable
        left_open = CopyPlan()

        def fails(function):
            def read(self, *args, **kwargs):
                if self == path:
                    raise PermissionError("locked")
                return function(self, *args, **kwargs)
            return read

        monkeypatch.setattr(Path, "open", fails(Path.open))
        monkeypatch.setattr(Path, "iterdir", fails(Path.iterdir))
        _show_orders_left_open(src, new, left_open)  # as for a preview that is refused

        [warning] = [w for w in left_open.structured_warnings if w["code"] == "ORDERS_NOT_KNOWN"]
        assert str(path) in warning["message"]
        assert "locked" in warning["message"]

    @pytest.mark.parametrize("content", ["{", "[]", ""])
    def test_a_state_file_that_stays_behind_and_cannot_be_read_is_reported(self, tmp_path, content):
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "range_inventory_ladder_ctrl_a.json").write_text(content, encoding="utf-8")
        write_controller(new, "c.yml", controller_id="ctrl_b")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_a": "skipped", "ctrl_b": "fresh_seed"}
        [warning] = [w for w in plan.structured_warnings if w["code"] == "ORDERS_NOT_KNOWN"]
        assert warning["controller_id"] == "ctrl_a"
        assert "range_inventory_ladder_ctrl_a.json' cannot be read" in warning["message"]


# ===========================================================================
# 13. API-3.3 — the files of the build that runs today
# ===========================================================================

@pytest.mark.asyncio
@pytest.mark.parametrize("ledger, purse", [
    (file_of_the_running_build("state.json", CID, "kraken"), file_of_the_running_build("state.purse.json", CID, "kraken")),
    (json.dumps(running_build_ledger(CID, connector_name="kraken"), indent=2).encode("utf-8"),
     json.dumps(running_build_journal(CID), indent=2).encode("utf-8")),
], ids=["written_by_it", "with_every_field"])
async def test_the_files_of_the_running_build_go_over_byte_for_byte(tmp_path, monkeypatch, patched_security, ledger, purse):
    bots = _build_bots_tree(tmp_path, monkeypatch, with_purse=True)
    files = {LEDGER: ledger, PURSE: purse}
    for name, content in files.items():
        (bots / "instances" / SRC_NAME / "data" / name).write_bytes(content)

    result = await preview(bots, graceful_repo(SRC_NAME))
    response = await make_service(make_run_docker_client()).create_hummingbot_instance(make_deployment())

    assert result["decisions"] == {CID: "copied"}
    assert orders_left_open(result["warnings"]) == []
    assert response["success"] is True
    for name, content in files.items():
        assert (bots / "instances" / NEW_NAME / "data" / name).read_bytes() == content
