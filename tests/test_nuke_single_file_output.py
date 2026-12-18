"""Single file detection of the Nuke Deadline submitter."""
import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("pyblish")
pytest.importorskip("ayon_core")

PLUGIN = (
    Path(__file__).resolve().parent.parent
    / "client/ayon_deadline/plugins/publish/nuke/submit_nuke_deadline.py"
)


def _load_plugin_module():
    spec = importlib.util.spec_from_file_location(
        "submit_nuke_deadline", PLUGIN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("path, expected", [
    ("/renders/v001/renderMain.mov", True),
    ("/renders/v001/renderMain.MP4", True),
    # older Write nodes keep a frame token on movie paths
    ("/renders/v001/renderMain.####.mov", True),
    ("/renders/v001/renderMain.%04d.mxf", True),
    ("/renders/v001/renderMain.exr", True),
    ("/renders/v001/renderMain.%04d.exr", False),
    ("/renders/v001/renderMain.####.exr", False),
    ("/renders/v001/renderMain.%d.png", False),
    # a token in a folder name is not a frame token
    ("/renders/%04d/renderMain.mov", True),
])
def test_is_single_file_output(path, expected):
    module = _load_plugin_module()
    assert module.is_single_file_output(path) is expected


class _Instance:
    def __init__(self, slate=False):
        self.data = {"render_target": "farm", "slate": slate}


@pytest.mark.parametrize("path, slate, expected", [
    ("/r/renderMain.mov", False, ["/r/renderMain.mov"]),
    # older Write node: one movie named by the first frame
    ("/r/renderMain.####.mov", False, ["/r/renderMain.1001.mov"]),
    ("/r/renderMain.%04d.mov", True, ["/r/renderMain.1000.mov"]),
    ("/r/renderMain.####.exr", False,
     ["/r/renderMain.1001.exr", "/r/renderMain.1002.exr"]),
])
def test_expected_files(path, slate, expected):
    module = _load_plugin_module()
    instance = _Instance(slate)
    module.NukeSubmitDeadline._expected_files(
        None, instance, path, 1001, 1002)
    assert instance.data["expectedFiles"] == expected
