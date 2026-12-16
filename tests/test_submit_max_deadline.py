"""Tests for MaxSubmitDeadline custom frames and frame fix handling."""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pyblish.api

from ayon_deadline.lib import PublishDeadlineJobInfo


SUBMIT_MAX_PATH = (
    Path(__file__).resolve().parent.parent
    / "client"
    / "ayon_deadline"
    / "plugins"
    / "publish"
    / "max"
    / "submit_max_deadline.py"
)


def _load_submit_max(monkeypatch):
    ayon_max = types.ModuleType("ayon_max")
    ayon_max_api = types.ModuleType("ayon_max.api")
    ayon_max_lib = types.ModuleType("ayon_max.api.lib")
    ayon_max_lib.get_current_renderer = lambda: None
    ayon_max_lib.get_multipass_setting = lambda *args, **kwargs: False
    monkeypatch.setitem(sys.modules, "ayon_max", ayon_max)
    monkeypatch.setitem(sys.modules, "ayon_max.api", ayon_max_api)
    monkeypatch.setitem(sys.modules, "ayon_max.api.lib", ayon_max_lib)

    spec = importlib.util.spec_from_file_location(
        "test_submit_max_deadline_mod", SUBMIT_MAX_PATH
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _make_instance(data: dict) -> pyblish.api.Instance:
    context = pyblish.api.Context()
    instance = context.create_instance("maxrenderMain")
    instance.data.update(data)
    return instance


def test_get_job_info_preserves_custom_frames_and_fallbacks(monkeypatch):
    """Preserve explicit custom Frames and fall back to handle/scene range."""
    mod = _load_submit_max(monkeypatch)
    plugin = mod.MaxSubmitDeadline()

    plugin._instance = _make_instance({
        "frameStart": 1001,
        "frameEnd": 1301,
        "frameStartHandle": 999,
        "frameEndHandle": 1303,
    })
    job_info = PublishDeadlineJobInfo(Frames="1001-1301x2")
    plugin.get_job_info(job_info)
    assert job_info.Frames == "1001-1301x2"

    # Uses frameStartHandle/frameEndHandle when present
    job_info_handles = PublishDeadlineJobInfo(Frames=None)
    plugin.get_job_info(job_info_handles)
    assert job_info_handles.Frames == "999-1303"

    # Falls back to frameStart/frameEnd when handle keys are absent
    plugin._instance = _make_instance({
        "frameStart": 1001,
        "frameEnd": 1301,
    })
    job_info_no_handles = PublishDeadlineJobInfo(Frames=None)
    plugin.get_job_info(job_info_no_handles)
    assert job_info_no_handles.Frames == "1001-1301"


def test_apply_frames_to_fix_with_custom_and_expected_ranges(monkeypatch):
    """_apply_frames_to_fix narrows customFrameRange and skips full sets."""
    mod = _load_submit_max(monkeypatch)
    plugin = mod.MaxSubmitDeadline()

    # Narrows customFrameRange when frames_to_render is a subset
    job_info_fix = PublishDeadlineJobInfo(Frames="1001-1009x2")
    inst_fix = _make_instance({
        "expectedFrameRange": list(range(1001, 1011)),
        "customFrameRange": [1001, 1003, 1005, 1007, 1009],
        "frames_to_render": [1003, 1007],
        "deadline": {"job_info": job_info_fix},
    })
    plugin._apply_frames_to_fix(inst_fix)
    assert job_info_fix.Frames == "1003,1007"
    assert job_info_fix.reuse_last_version is True

    # No-op when all customFrameRange frames are rendered
    job_info_custom_full = PublishDeadlineJobInfo(Frames="1001-1009x2")
    inst_custom_full = _make_instance({
        "expectedFrameRange": list(range(1001, 1011)),
        "customFrameRange": [1001, 1003, 1005, 1007, 1009],
        "frames_to_render": [1001, 1003, 1005, 1007, 1009],
        "deadline": {"job_info": job_info_custom_full},
    })
    plugin._apply_frames_to_fix(inst_custom_full)
    assert job_info_custom_full.Frames == "1001-1009x2"
    assert job_info_custom_full.reuse_last_version is None

    # No-op when customFrameRange is absent and expectedFrameRange is covered
    job_info_expected_full = PublishDeadlineJobInfo(Frames=None)
    inst_expected_full = _make_instance({
        "expectedFrameRange": [1001, 1002, 1003],
        "frames_to_render": [1001, 1002, 1003],
        "deadline": {"job_info": job_info_expected_full},
    })
    plugin._apply_frames_to_fix(inst_expected_full)
    assert job_info_expected_full.Frames is None
    assert job_info_expected_full.reuse_last_version is None
