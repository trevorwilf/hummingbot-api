"""Phase 3 tests: config-derived copy set + per-controller semantics (design §6).

Covers ``services.resume_service.compute_copy_plan``:

  * default state-file name / custom ``state_file_name``
  * absolute ``state_file_name`` -> skip + loud warning (never copied)
  * ``.owner`` identity: mismatch -> abort; missing x2 (default-named warn+copy;
    custom-named -> OWNER_MISMATCH, identity unverifiable)
  * zero-length / unparseable ledger -> LEDGER_INVALID abort
  * no ledger in source -> warn + fresh_seed for that controller only
  * source ledger for a controller not in the deploy -> skipped (logged)
  * sqlite half on/off via a fixture ``conf_client.yml``
  * ``resume_extra_paths``: ok / escape (``..`` and a symlink pointing outside)
    / missing
  * never-copy exclusion list honored

All filesystem via ``tmp_path``. No Docker, no DB, no network.
"""

import contextlib
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from ledger_fixtures import valid_ledger_payload
from services.resume_service import (
    CopyItem,
    CopyPlan,
    ResolvedSource,
    ResumeAbortReason,
    ResumeError,
    _execute_copy_plan,
    _is_excluded,
    compute_copy_plan,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def link_dir_out_of_tree(link: "os.PathLike", target: "os.PathLike") -> None:
    """Create ``link`` as a directory link to ``target``, or FAIL the test.

    The C1 runtime-containment tests are the only coverage of the symlink escape,
    so they must never silently vanish. A ``pytest.skip`` here would mean the
    security invariant is unproven on exactly the platform whose path semantics
    make it interesting — a green suite that verified nothing.

    Symlink creation on Windows needs SeCreateSymbolicLinkPrivilege (Developer
    Mode or admin). Directory JUNCTIONS need no privilege and are resolved by
    ``Path.resolve`` identically, so they exercise the same code path. We try a
    symlink, fall back to a junction, and fail loudly if neither is available
    rather than skipping.
    """
    try:
        os.symlink(target, link, target_is_directory=True)
        return
    except (OSError, NotImplementedError) as symlink_exc:
        if os.name != "nt":
            pytest.fail(
                f"Could not create the symlink this containment test requires "
                f"({symlink_exc}). Refusing to skip: that would leave CONTRACT C1's "
                f"runtime half unverified."
            )
        try:
            import _winapi

            _winapi.CreateJunction(str(target), str(link))
        except Exception as junction_exc:
            pytest.fail(
                f"Could not create a symlink ({symlink_exc}) or a junction "
                f"({junction_exc}) for this containment test. Refusing to skip: that "
                f"would leave CONTRACT C1's runtime half unverified on this host."
            )


def put_a_link_to_a_file(link: Path, target: Path, monkeypatch) -> None:
    """Windows allows a link to a file only with a special right. Without it a copy of the file is taken for a link that
    leads to ``target``, so that the test never skips."""
    try:
        os.symlink(target, link)
    except OSError:
        link.write_bytes(target.read_bytes())
        is_a_link, resolve = Path.is_symlink, Path.resolve
        monkeypatch.setattr(Path, "is_symlink", lambda path: path.name == link.name or is_a_link(path))
        monkeypatch.setattr(
            Path, "resolve", lambda path, strict=False: resolve(target if path.name == link.name else path, strict))


def make_dep(extra_paths=None, allow_absolute_state_file_name=False):
    """A minimal deploy stand-in — compute_copy_plan reads resume_extra_paths and
    the CONTRACT C1 opt-out.

    A SimpleNamespace (not the pydantic model) is used deliberately so the
    escape test can pass a ``..`` path that the model layer would reject — the
    point is to prove the *service* guard fails closed independently.
    """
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


def write_controller(
    new_instance_dir,
    filename,
    *,
    controller_id,
    state_file_name=None,
    controller_name="range_inventory_ladder",
    extra=None,
):
    cdir = new_instance_dir / "conf" / "controllers"
    cdir.mkdir(parents=True, exist_ok=True)
    doc = {
        "id": controller_id,
        "controller_name": controller_name,
        "controller_type": "market_making",
        # Match the ledger fixture's identity. The engine compares these against
        # its RESOLVED config, falling back to its model defaults (binance /
        # ETH-USDT) for anything the YAML omits — so a staged config without them
        # would rightly abort the copy (CDX-M02/CDX-R02) and mask what these
        # tests are actually about.
        "connector_name": "nonkyc",
        "trading_pair": "XMR-USDT",
    }
    if state_file_name is not None:
        doc["state_file_name"] = state_file_name
    if extra:
        doc.update(extra)
    (cdir / filename).write_text(yaml.safe_dump(doc), encoding="utf-8")


def write_conf_client(new_instance_dir, db_engine="sqlite"):
    cdir = new_instance_dir / "conf"
    cdir.mkdir(parents=True, exist_ok=True)
    doc = {} if db_engine is None else {"db_mode": {"db_engine": db_engine}}
    (cdir / "conf_client.yml").write_text(yaml.safe_dump(doc), encoding="utf-8")


def write_ledger(
    source, filename, content=None, owner_id=..., ledger_controller_id="ctrl_a"
):
    """Write a ledger file in the source data/. ``owner_id=...`` (sentinel)
    means "no .owner sidecar"; ``owner_id=None`` writes a sidecar with no id.

    The body defaults to a VALID engine envelope (CDX-M02). It used to be
    ``{"seed_value_quote": 100}``, which the old length+JSON validator accepted —
    but it was never a ledger the engine would load, so every "copied" assertion
    below was really asserting that a file the bot quarantines got copied. The
    envelope validator makes that fixture a LEDGER_INVALID abort, so it is now
    built from the engine's contract (see ``tests/ledger_fixtures``).

    ``ledger_controller_id`` is the ledger's INTERNAL controller_id and must equal
    the canonical id of the controller under test — it is deliberately separate
    from ``owner_id`` so the owner-mismatch tests still isolate the SIDECAR as the
    only thing that disagrees.

    ``content`` (an explicit string) still writes bytes verbatim, which is what
    the zero-length and bad-JSON syntax tests need.
    """
    p = source.data_dir / filename
    if content is None:
        content = json.dumps(valid_ledger_payload(ledger_controller_id))
    p.write_text(content, encoding="utf-8")
    if owner_id is not ...:
        marker = {"pid": 1, "started_at": 1.0}
        if owner_id is not None:
            marker["controller_id"] = owner_id
        (source.data_dir / f"{filename}.owner").write_text(
            json.dumps(marker, sort_keys=True), encoding="utf-8"
        )
    return p


def kinds(plan, kind):
    return [it for it in plan.items if it.kind == kind]


# ---------------------------------------------------------------------------
# Small unit helpers
# ---------------------------------------------------------------------------

class TestUnitHelpers:
    def test_exclusions(self):
        assert _is_excluded("range_inventory_ladder_x.diagnostic_20260101-000000.jsonl")
        assert _is_excluded("something.tmp")
        assert _is_excluded("hummingbot_logs.log")
        assert not _is_excluded("range_inventory_ladder_x.json")
        assert not _is_excluded("trades.sqlite")


# ---------------------------------------------------------------------------
# Default / custom names
# ---------------------------------------------------------------------------

class TestNames:
    def test_default_name_copies_ledger_and_owner(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_a": "copied"}
        assert {it.kind for it in plan.files_to_copy} == {"ledger", "owner"}
        ledger = kinds(plan, "ledger")[0]
        assert ledger.src == src.data_dir / "range_inventory_ladder_ctrl_a.json"
        assert ledger.dst == new / "data" / "range_inventory_ladder_ctrl_a.json"
        assert ledger.controller_id == "ctrl_a"

    def test_custom_state_file_name(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "my_ledger.json", owner_id="ctrl_b", ledger_controller_id="ctrl_b")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_b", state_file_name="my_ledger.json")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_b": "copied"}
        ledger = kinds(plan, "ledger")[0]
        assert ledger.dst == new / "data" / "my_ledger.json"

    def test_non_ladder_controller_ignored(self, tmp_path):
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="pmm_1", controller_name="pmm_simple")

        plan = compute_copy_plan(new, src, make_dep())
        assert plan.decisions == {}
        assert plan.files_to_copy == []


# ---------------------------------------------------------------------------
# CONTRACT C1 — state_file_name path contract (CDX-007 / CLA-004)
# ---------------------------------------------------------------------------
#
# SPEC CHANGE (this phase): an absolute ``state_file_name`` used to be SKIPPED and
# the deploy allowed to succeed — the fail-open CDX-007 names. It now aborts, and
# the skip is reachable only behind the explicit ``allow_absolute_state_file_name``
# opt-out, which permits ABSOLUTE paths and never traversal.
#
# Every expected value below is derived from CONTRACT C1 as written in the batch
# prompt (and mirrored in services/state_file_contract.py), not from running the
# implementation.

class TestC1PathContract:
    """The C1 reject set: every one of these must ABORT the deploy."""

    def test_posix_absolute_aborts(self, tmp_path):
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="/tmp/x.json")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_windows_drive_absolute_aborts(self, tmp_path):
        """``C:\\x.json`` is a single RELATIVE component to PurePosixPath and
        normalizes to a strict descendant of data/ — a POSIX-only check accepts it.
        C1 requires both flavors, so it is refused on the Linux host too."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="C:\\x.json")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_unc_path_aborts(self, tmp_path):
        """Same blindness as the drive case: ``\\\\share\\x`` is one relative
        component under PurePosixPath."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="\\\\share\\x")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_traversal_aborts(self, tmp_path):
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="../conf/x.yml")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_traversal_aborts_even_with_optout(self, tmp_path):
        """C1: the opt-out permits ABSOLUTE paths only, never traversal."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="../conf/x.yml")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(allow_absolute_state_file_name=True))
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_absolute_traversal_aborts_even_with_optout(self, tmp_path):
        """``/tmp/../etc/x.json`` is absolute AND traversing. C1 checks traversal
        FIRST, so the opt-out must not rescue it."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(
            new, "c.yml", controller_id="ctrl_c", state_file_name="/tmp/../etc/x.json"
        )

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(allow_absolute_state_file_name=True))
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_backslash_traversal_aborts(self, tmp_path):
        """``sub\\..\\..\\x.json`` hides its '..' from PurePosixPath entirely (one
        opaque component). Only the Windows flavor sees the traversal."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(
            new, "c.yml", controller_id="ctrl_c", state_file_name="sub\\..\\..\\x.json"
        )

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_dot_aborts(self, tmp_path):
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name=".")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_non_string_aborts(self, tmp_path):
        """C1 accepts unset or a str. A YAML ``state_file_name: 5`` is neither, and
        the old code would have str()'d it into a filename."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name=5)

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_drive_relative_aborts_even_with_optout(self, tmp_path):
        """``C:`` has a drive but is_absolute() is False, so it is NOT an absolute
        path and the opt-out (absolute paths only) must not admit it. Mirrors the
        engine rejecting it after its own opt-out early-return."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="C:")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(allow_absolute_state_file_name=True))
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_root_relative_aborts_even_with_optout(self, tmp_path):
        """``\\x.json`` is rooted under the Windows flavor but not absolute (no
        drive) — same reasoning as the drive-relative case."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="\\x.json")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(allow_absolute_state_file_name=True))
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_nothing_planned_when_c1_aborts(self, tmp_path):
        """The abort must leave no plan behind: a controller with a valid ledger
        earlier in the same deploy must not end up half-planned."""
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        new = new_instance(tmp_path)
        write_controller(new, "a.yml", controller_id="ctrl_a")
        write_controller(new, "b.yml", controller_id="ctrl_b", state_file_name="/tmp/x.json")

        with pytest.raises(ResumeError):
            compute_copy_plan(new, src, make_dep())
        # Nothing was copied: compute_copy_plan is read-only and the deploy aborts
        # before _execute_copy_plan ever runs.
        assert not (new / "data").exists()


class TestC1Accepted:
    """The C1 accept set."""

    def test_relative_subdir_planned_normally(self, tmp_path):
        src = make_source(tmp_path)
        (src.data_dir / "sub").mkdir()
        write_ledger(src, "sub/x.json", owner_id="ctrl_c", ledger_controller_id="ctrl_c")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="sub/x.json")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_c": "copied"}
        ledger = kinds(plan, "ledger")[0]
        assert ledger.src == src.data_dir / "sub" / "x.json"
        assert ledger.dst == new / "data" / "sub" / "x.json"

    def test_whitespace_is_stripped_to_canonical(self, tmp_path):
        """C1: the canonical value is the STRIPPED string."""
        src = make_source(tmp_path)
        write_ledger(src, "my_ledger.json", owner_id="ctrl_c", ledger_controller_id="ctrl_c")
        new = new_instance(tmp_path)
        write_controller(
            new, "c.yml", controller_id="ctrl_c", state_file_name="  my_ledger.json  "
        )

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_c": "copied"}
        assert kinds(plan, "ledger")[0].dst == new / "data" / "my_ledger.json"

    def test_empty_after_strip_uses_default_name(self, tmp_path):
        """C1: empty-after-strip maps to unset, which selects the engine's DEFAULT
        state file name. Not fail-open — the controller still resumes."""
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_c.json", owner_id="ctrl_c", ledger_controller_id="ctrl_c")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="   ")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_c": "copied"}
        assert kinds(plan, "ledger")[0].dst == (
            new / "data" / "range_inventory_ladder_ctrl_c.json"
        )


class TestC1OptOut:
    def test_absolute_skipped_with_structured_warning(self, tmp_path):
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(
            new, "c.yml", controller_id="ctrl_c", state_file_name="/mnt/shared/ledger.json"
        )

        plan = compute_copy_plan(new, src, make_dep(allow_absolute_state_file_name=True))

        assert plan.decisions == {"ctrl_c": "skipped"}
        assert plan.files_to_copy == []  # nothing physically copied
        markers = kinds(plan, "absolute_skipped")
        assert len(markers) == 1 and markers[0].dst is None
        # Structured, not just prose: this is what reaches the response body.
        entries = [
            w for w in plan.structured_warnings
            if w["code"] == "STATE_FILE_ABSOLUTE_SKIPPED"
        ]
        assert len(entries) == 1
        assert entries[0]["controller_id"] == "ctrl_c"
        assert entries[0]["state_file_name"] == "/mnt/shared/ledger.json"

    def test_optout_default_is_off(self, tmp_path):
        """A deploy stand-in with NO opt-out attribute at all must still abort —
        the getattr default is the fail-closed one."""
        src = make_source(tmp_path)
        new = new_instance(tmp_path)
        write_controller(
            new, "c.yml", controller_id="ctrl_c", state_file_name="/mnt/shared/ledger.json"
        )

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, SimpleNamespace(resume_extra_paths=None))
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID


class TestC1RuntimeContainment:
    """The runtime half: lexically-clean names that escape via a symlink."""

    def test_symlink_escape_in_destination_aborts(self, tmp_path):
        """``sub/x.json`` is C1-clean lexically, but if the new instance's
        ``data/sub`` is a symlink out of data/, the ledger would be WRITTEN
        outside. Only resolving catches this."""
        src = make_source(tmp_path)
        (src.data_dir / "sub").mkdir()
        write_ledger(src, "sub/x.json", owner_id="ctrl_c", ledger_controller_id="ctrl_c")

        new = new_instance(tmp_path)
        outside = tmp_path / "outside"
        outside.mkdir()
        new_data = new / "data"
        new_data.mkdir(parents=True)
        link_dir_out_of_tree(new_data / "sub", outside)

        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="sub/x.json")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID

    def test_symlink_escape_in_source_aborts(self, tmp_path):
        """The mirror case: reading the ledger THROUGH a symlink that leaves the
        source data/ would copy an arbitrary file forward as this controller's state."""
        src = make_source(tmp_path)
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "x.json").write_text('{"seed_value_quote": 1}', encoding="utf-8")
        link_dir_out_of_tree(src.data_dir / "sub", outside)

        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_c", state_file_name="sub/x.json")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason is ResumeAbortReason.STATE_FILE_PATH_INVALID


# ---------------------------------------------------------------------------
# .owner identity
# ---------------------------------------------------------------------------

class TestOwnerIdentity:
    def test_owner_mismatch_aborts(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="SOMEONE_ELSE")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason == ResumeAbortReason.OWNER_MISMATCH

    def test_owner_missing_default_named_warns_and_copies(self, tmp_path):
        # Default-named ledger embeds the id in the filename -> identity OK.
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id=...)  # no sidecar
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_a": "copied"}
        assert {it.kind for it in plan.files_to_copy} == {"ledger"}  # no owner item
        assert any("no '.owner'" in w or "no `.owner`" in w or ".owner" in w for w in plan.warnings)

    def test_owner_missing_custom_named_aborts(self, tmp_path):
        # Custom name carries no id -> identity unverifiable -> fail closed.
        src = make_source(tmp_path)
        write_ledger(src, "custom.json", owner_id=...)  # no sidecar
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a", state_file_name="custom.json")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason == ResumeAbortReason.OWNER_MISMATCH

    def test_owner_unparseable_aborts(self, tmp_path):
        src = make_source(tmp_path)
        p = write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id=...)
        (src.data_dir / f"{p.name}.owner").write_text("{ not json", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason == ResumeAbortReason.OWNER_MISMATCH


# ---------------------------------------------------------------------------
# Ledger validity
# ---------------------------------------------------------------------------

class TestLedgerValidity:
    def test_zero_length_aborts(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", content="", owner_id="ctrl_a")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason == ResumeAbortReason.LEDGER_INVALID

    def test_bad_json_aborts(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(
            src, "range_inventory_ladder_ctrl_a.json", content="{ not: valid", owner_id="ctrl_a"
        )
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())
        assert exc.value.reason == ResumeAbortReason.LEDGER_INVALID


# ---------------------------------------------------------------------------
# Fresh-seed / skip
# ---------------------------------------------------------------------------

class TestFreshSeedAndSkip:
    def test_no_ledger_fresh_seeds_with_warning(self, tmp_path):
        src = make_source(tmp_path)  # empty source data/
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_new")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions == {"ctrl_new": "fresh_seed"}
        assert plan.files_to_copy == []
        assert any("fresh" in w.lower() for w in plan.warnings)

    def test_source_ledger_not_deployed_is_skipped(self, tmp_path):
        src = make_source(tmp_path)
        # Deployed controller with a valid ledger.
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        # Orphan ledger for a controller NOT in the deploy.
        write_ledger(src, "range_inventory_ladder_ctrl_z.json", owner_id="ctrl_z", ledger_controller_id="ctrl_z")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep())

        assert plan.decisions["ctrl_a"] == "copied"
        assert plan.decisions["ctrl_z"] == "skipped"
        # The orphan is never queued for copy.
        copied_srcs = {it.src.name for it in plan.files_to_copy}
        assert "range_inventory_ladder_ctrl_z.json" not in copied_srcs


# ---------------------------------------------------------------------------
# SQLite half
# ---------------------------------------------------------------------------

class TestSqlite:
    def test_sqlite_deployment_copies_db_and_journal(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        (src.data_dir / "trades.sqlite").write_text("db", encoding="utf-8")
        (src.data_dir / "trades.sqlite-journal").write_text("j", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="sqlite")

        plan = compute_copy_plan(new, src, make_dep())

        names = {it.src.name for it in plan.files_to_copy}
        assert "trades.sqlite" in names
        assert "trades.sqlite-journal" in names
        assert kinds(plan, "sqlite") and kinds(plan, "sqlite_journal")

    def test_postgres_deployment_copies_no_sqlite(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        (src.data_dir / "trades.sqlite").write_text("db", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="postgresql")

        plan = compute_copy_plan(new, src, make_dep())

        names = {it.src.name for it in plan.files_to_copy}
        assert "trades.sqlite" not in names
        assert kinds(plan, "sqlite") == []

    def test_missing_conf_client_defaults_to_sqlite(self, tmp_path):
        # Engine default is DBSqliteMode -> a missing conf_client.yml is sqlite.
        src = make_source(tmp_path)
        (src.data_dir / "trades.sqlite").write_text("db", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")  # no conf_client.yml

        plan = compute_copy_plan(new, src, make_dep())
        assert "trades.sqlite" in {it.src.name for it in plan.files_to_copy}

    @pytest.fixture
    def killed(self, tmp_path):
        """A source whose bot was killed: what it wrote last is only in the ``-wal`` file. And the new instance."""
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        write = (
            "import os, sqlite3, sys; db = sqlite3.connect(sys.argv[1]); db.execute('PRAGMA journal_mode=WAL');"
            "db.execute('CREATE TABLE trades (amount TEXT)'); db.execute(\"INSERT INTO trades VALUES ('1.5')\");"
            "db.commit(); os._exit(0)"
        )
        subprocess.run([sys.executable, "-c", write, str(src.data_dir / "trades.sqlite")], check=True, timeout=60)
        assert (src.data_dir / "trades.sqlite-wal").stat().st_size > 0
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="sqlite")
        return src, new

    def test_a_database_that_was_not_closed_is_refused(self, killed):
        src, new = killed

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())

        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        assert "trades.sqlite-wal" in exc.value.message

    def test_a_database_that_was_not_closed_is_copied_whole_when_the_caller_accepts_it(self, killed):
        src, new = killed
        deployment = make_dep()
        deployment.resume_accept_ungraceful = True

        plan = compute_copy_plan(new, src, deployment)
        _execute_copy_plan(plan, new / "data")

        assert [w["file"] for w in plan.structured_warnings if w["code"] == "SQLITE_NOT_CLOSED"] == ["trades.sqlite-wal"]
        for name in ("trades.sqlite", "trades.sqlite-wal", "trades.sqlite-shm"):
            assert (new / "data" / name).read_bytes() == (src.data_dir / name).read_bytes()
        with contextlib.closing(sqlite3.connect(new / "data" / "trades.sqlite")) as db:
            assert db.execute("SELECT amount FROM trades").fetchall() == [("1.5",)]

    def test_an_empty_wal_file_is_copied_with_its_database(self, tmp_path):
        """SQLite can leave the companions behind when the database is closed. Nothing is in them then."""
        src = make_source(tmp_path)
        for name, content in (("trades.sqlite", b"db"), ("trades.sqlite-wal", b""), ("trades.sqlite-shm", b"index")):
            (src.data_dir / name).write_bytes(content)
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="sqlite")

        plan = compute_copy_plan(new, src, make_dep())

        assert {it.kind: it.dst for it in plan.files_to_copy} == {
            "sqlite": new / "data" / "trades.sqlite",
            "sqlite_wal": new / "data" / "trades.sqlite-wal",
            "sqlite_shm": new / "data" / "trades.sqlite-shm",
        }

    def test_a_postgres_deployment_does_not_look_at_the_companions(self, killed):
        src, new = killed
        write_conf_client(new, db_engine="postgresql")

        assert {it.kind for it in compute_copy_plan(new, src, make_dep()).files_to_copy} == {"ledger", "owner"}

    @pytest.mark.parametrize("name", ["trades.sqlite", "trades.sqlite-journal", "trades.sqlite-wal", "trades.sqlite-shm"])
    @pytest.mark.parametrize("leads_out", [True, False], ids=["out of the source", "to another place in data"])
    def test_a_link_in_the_place_of_one_of_the_files_is_refused(self, tmp_path, monkeypatch, name, leads_out):
        """SQLite puts the companions next to the file that a link leads to, and that can be outside of the source."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        target = (tmp_path if leads_out else src.data_dir) / "elsewhere"
        target.write_bytes(b"")
        (src.data_dir / "trades.sqlite").write_bytes(b"db")
        (src.data_dir / name).unlink(missing_ok=True)
        put_a_link_to_a_file(src.data_dir / name, target, monkeypatch)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="sqlite")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep())

        assert exc.value.reason is ResumeAbortReason.EXTRA_PATH_ESCAPE
        assert name in exc.value.message


# ---------------------------------------------------------------------------
# resume_extra_paths
# ---------------------------------------------------------------------------

class TestExtraPaths:
    def test_extra_path_ok(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        (src.data_dir / "sub").mkdir()
        (src.data_dir / "sub" / "extra.bin").write_text("x", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        plan = compute_copy_plan(new, src, make_dep(extra_paths=["sub/extra.bin"]))

        extras = kinds(plan, "extra")
        assert len(extras) == 1
        assert extras[0].dst == new / "data" / "sub" / "extra.bin"

    @pytest.fixture
    def with_database(self, tmp_path):
        """A database in a subfolder of the source, and a new instance on Postgres: only an extra path copies it."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        for name, content in (("x.sqlite", b"db"), ("x.sqlite-wal", b""), ("x.sqlite-shm", b"index")):
            (src.data_dir / "sub" / name).write_bytes(content)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="postgresql")
        return src, new

    @pytest.mark.parametrize("extra_path", ["sub/x.sqlite", "sub", "sub/x.sqlite-wal", "sub/x.sqlite-shm"])
    def test_a_database_goes_over_with_its_companions(self, with_database, extra_path):
        """All of them, whichever is named. A companion without its database is of no use."""
        src, new = with_database

        plan = compute_copy_plan(new, src, make_dep(extra_paths=[extra_path]))
        files = _execute_copy_plan(plan, new / "data")

        assert sorted(entry["name"] for entry in files) == ["sub/x.sqlite", "sub/x.sqlite-shm", "sub/x.sqlite-wal"]
        assert (new / "data" / "sub" / "x.sqlite-shm").read_bytes() == b"index"

    @pytest.mark.parametrize("extra_path", ["sub/x.sqlite", "sub", "sub/x.sqlite-wal"])
    def test_a_database_that_was_not_closed_is_refused_unless_accepted(self, with_database, extra_path):
        src, new = with_database
        (src.data_dir / "sub" / "x.sqlite-wal").write_bytes(b"not in the database yet")
        deployment = make_dep(extra_paths=[extra_path])

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, deployment)
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        assert "x.sqlite-wal" in exc.value.message

        deployment.resume_accept_ungraceful = True
        plan = compute_copy_plan(new, src, deployment)
        _execute_copy_plan(plan, new / "data")
        assert [w["file"] for w in plan.structured_warnings if w["code"] == "SQLITE_NOT_CLOSED"] == ["sub/x.sqlite-wal"]
        assert {path.name: path.read_bytes() for path in (new / "data" / "sub").iterdir()} == {
            "x.sqlite": b"db", "x.sqlite-wal": b"not in the database yet", "x.sqlite-shm": b"index"}

    @pytest.mark.parametrize("extra_path", ["sub/x.sqlite", "sub", "sub/x.sqlite-shm"])
    @pytest.mark.parametrize("leads_out", [True, False], ids=["out of the source", "to another place in data"])
    def test_a_link_in_the_place_of_a_companion_is_refused(self, with_database, tmp_path, monkeypatch, extra_path, leads_out):
        src, new = with_database
        target = (tmp_path if leads_out else src.data_dir) / "elsewhere"
        target.write_bytes(b"")
        (src.data_dir / "sub" / "x.sqlite-wal").unlink()
        put_a_link_to_a_file(src.data_dir / "sub" / "x.sqlite-wal", target, monkeypatch)

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=[extra_path]))

        assert exc.value.reason is ResumeAbortReason.EXTRA_PATH_ESCAPE

    def test_a_database_behind_a_link_in_a_folder_is_looked_at_too(self, with_database):
        """The copy of a folder follows a link to another one, so that database goes over as well."""
        src, new = with_database
        (src.data_dir / "sub" / "x.sqlite-wal").write_bytes(b"not in the database yet")
        (src.data_dir / "folder").mkdir()
        link_dir_out_of_tree(src.data_dir / "folder" / "link", src.data_dir / "sub")
        deployment = make_dep(extra_paths=["folder"])

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, deployment)
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE

        deployment.resume_accept_ungraceful = True
        plan = compute_copy_plan(new, src, deployment)
        _execute_copy_plan(plan, new / "data")
        name = "folder/link/x.sqlite-wal"
        assert [w["file"] for w in plan.structured_warnings if w["code"] == "SQLITE_NOT_CLOSED"] == [name]
        assert (new / "data" / name).read_bytes() == b"not in the database yet"

    @pytest.mark.parametrize("leads_to", ["out of the source", "back"])
    def test_a_folder_with_a_link_that_cannot_be_copied_is_refused(self, with_database, tmp_path, leads_to):
        src, new = with_database
        outside = tmp_path / "outside"
        outside.mkdir()
        link_dir_out_of_tree(src.data_dir / "sub" / "link", src.data_dir / "sub" if leads_to == "back" else outside)

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=["sub"]))

        assert exc.value.reason is ResumeAbortReason.EXTRA_PATH_ESCAPE

    def test_a_file_that_is_no_database_brings_nothing_along(self, tmp_path):
        """These only have the endings that SQLite uses. Each goes over when it is named, whatever it holds."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        for name in ("notes", "notes-journal", "notes-wal", "notes-shm"):
            (src.data_dir / name).write_bytes(b"text")
        write_controller(new, "c.yml", controller_id="ctrl_a")

        for extra_paths in (["notes"], ["notes-wal"]):
            plan = compute_copy_plan(new, src, make_dep(extra_paths=extra_paths))
            assert [item.dst for item in plan.files_to_copy] == [new / "data" / name for name in extra_paths]

    @pytest.mark.parametrize("ending", ["-journal", "-wal", "-shm"])
    def test_the_file_next_to_it_is_not_read_outside_of_the_source(self, tmp_path, monkeypatch, ending):
        """To know whether ``notes-wal`` belongs to a database, ``notes`` is looked at. Nobody has asked for that one."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        outside = tmp_path / "outside.txt"
        outside.write_bytes(b"text of somebody else")
        (src.data_dir / f"notes{ending}").write_bytes(b"text")
        put_a_link_to_a_file(src.data_dir / "notes", outside, monkeypatch)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        opened, open_file = [], Path.open

        def noted(path, *args, **kwargs):
            opened.append(path.name)
            return open_file(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", noted)
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=[f"notes{ending}"]))

        assert exc.value.reason is ResumeAbortReason.EXTRA_PATH_ESCAPE
        assert f"notes{ending}" in opened  # the one that was asked for
        assert not {"notes", "outside.txt"} & set(opened)

    @pytest.mark.parametrize("extra_path", ["sub/history.db", "sub/history.db-wal", "sub"])
    def test_a_file_that_cannot_be_read_is_not_taken_for_an_ordinary_one(self, tmp_path, monkeypatch, extra_path):
        """It could be a database, and would go over without its companions."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        (src.data_dir / "sub").mkdir()
        with contextlib.closing(sqlite3.connect(src.data_dir / "sub" / "history.db")) as db:
            db.execute("CREATE TABLE trades (amount TEXT)")
            db.commit()
        (src.data_dir / "sub" / "history.db-wal").write_bytes(b"")
        write_controller(new, "c.yml", controller_id="ctrl_a")
        failures, open_file = [PermissionError("locked for a moment")], Path.open

        def fails_once(path, *args, **kwargs):
            if path.name == "history.db" and failures:
                raise failures.pop()
            return open_file(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", fails_once)
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=[extra_path]))
        assert exc.value.reason is ResumeAbortReason.COPY_IO_ERROR
        assert "history.db" in exc.value.message

        _execute_copy_plan(compute_copy_plan(new, src, make_dep(extra_paths=[extra_path])), new / "data")
        assert {path.name for path in (new / "data" / "sub").iterdir()} == {"history.db", "history.db-wal"}

    @pytest.mark.parametrize("extra_path", ["history.db", "history.db-wal"])
    def test_a_database_with_another_ending_is_known_by_its_content(self, tmp_path, extra_path):
        src, new = make_source(tmp_path), new_instance(tmp_path)
        with contextlib.closing(sqlite3.connect(src.data_dir / "history.db")) as db:
            db.execute("CREATE TABLE trades (amount TEXT)")
            db.commit()
        (src.data_dir / "history.db-wal").write_bytes(b"not in the database yet")
        write_controller(new, "c.yml", controller_id="ctrl_a")
        deployment = make_dep(extra_paths=[extra_path])

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, deployment)
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE

        deployment.resume_accept_ungraceful = True
        plan = compute_copy_plan(new, src, deployment)
        assert {item.dst.name for item in plan.files_to_copy} == {"history.db", "history.db-wal"}

    def test_a_database_whose_own_name_ends_like_a_companion_is_none(self, tmp_path):
        """Its content is not what another database has still to take over. Its own companions are looked at."""
        src, new = make_source(tmp_path), new_instance(tmp_path)
        with contextlib.closing(sqlite3.connect(src.data_dir / "history-wal")) as db:
            db.execute("CREATE TABLE trades (amount TEXT)")
            db.commit()
        write_controller(new, "c.yml", controller_id="ctrl_a")
        deployment = make_dep(extra_paths=["history-wal"])

        plan = compute_copy_plan(new, src, deployment)
        assert [item.dst for item in plan.files_to_copy] == [new / "data" / "history-wal"]
        assert "SQLITE_NOT_CLOSED" not in [w["code"] for w in plan.structured_warnings]

        (src.data_dir / "history-wal-wal").write_bytes(b"not in the database yet")
        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, deployment)
        assert exc.value.reason is ResumeAbortReason.UNGRACEFUL_SOURCE
        assert "history-wal-wal" in exc.value.message

    def test_a_database_that_is_planned_twice_is_reported_once(self, with_database):
        src, new = with_database
        write_conf_client(new, db_engine="sqlite")
        (src.data_dir / "trades.sqlite").write_bytes(b"db")
        (src.data_dir / "trades.sqlite-wal").write_bytes(b"not in the database yet")
        deployment = make_dep(extra_paths=["trades.sqlite"])
        deployment.resume_accept_ungraceful = True

        plan = compute_copy_plan(new, src, deployment)

        assert [w["file"] for w in plan.structured_warnings if w["code"] == "SQLITE_NOT_CLOSED"] == ["trades.sqlite-wal"]

    def test_extra_path_escape_via_dotdot(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        (tmp_path / "outside.txt").write_text("secret", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=["../../outside.txt"]))
        assert exc.value.reason == ResumeAbortReason.EXTRA_PATH_ESCAPE

    def test_extra_path_escape_via_symlink(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        outside = tmp_path / "outside_dir"
        outside.mkdir()
        (outside / "target.txt").write_text("secret", encoding="utf-8")
        link = src.data_dir / "link.txt"
        try:
            os.symlink(outside / "target.txt", link)
        except (OSError, NotImplementedError):
            pytest.skip("symlink creation not supported on this platform/privilege level")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=["link.txt"]))
        assert exc.value.reason == ResumeAbortReason.EXTRA_PATH_ESCAPE

    def test_extra_path_missing(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")

        with pytest.raises(ResumeError) as exc:
            compute_copy_plan(new, src, make_dep(extra_paths=["nope.bin"]))
        assert exc.value.reason == ResumeAbortReason.EXTRA_PATH_MISSING


# ---------------------------------------------------------------------------
# Exclusions
# ---------------------------------------------------------------------------

class TestExclusions:
    def test_never_copy_list_honored(self, tmp_path):
        src = make_source(tmp_path)
        write_ledger(src, "range_inventory_ladder_ctrl_a.json", owner_id="ctrl_a")
        # Junk that must never be copied, even with sqlite on.
        (src.data_dir / "range_inventory_ladder_ctrl_a.diagnostic_20260101-000000.jsonl").write_text(
            "{}", encoding="utf-8"
        )
        (src.data_dir / "leftover.tmp").write_text("x", encoding="utf-8")
        (src.data_dir / "hb.log").write_text("x", encoding="utf-8")
        new = new_instance(tmp_path)
        write_controller(new, "c.yml", controller_id="ctrl_a")
        write_conf_client(new, db_engine="sqlite")

        plan = compute_copy_plan(new, src, make_dep())

        copied = {it.src.name for it in plan.files_to_copy}
        assert not any(_is_excluded(n) for n in copied)
        assert "leftover.tmp" not in copied
        assert "hb.log" not in copied


# ---------------------------------------------------------------------------
# Dataclass sanity
# ---------------------------------------------------------------------------

class TestDataclasses:
    def test_copyitem_copyable(self, tmp_path):
        a = CopyItem(src=tmp_path / "x", dst=tmp_path / "y", controller_id="c", kind="ledger")
        b = CopyItem(src=tmp_path / "x", dst=None, controller_id="c", kind="absolute_skipped")
        assert a.copyable and not b.copyable
        plan = CopyPlan(items=[a, b])
        assert plan.files_to_copy == [a]
