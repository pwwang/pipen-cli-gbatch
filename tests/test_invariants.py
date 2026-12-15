from diot import Diot
from pipen_cli_gbatch.mixin import CliGbatchDaemonMixin


def test_add_mount_normalizes():
    obj = object.__new__(CliGbatchDaemonMixin)
    obj.config = Diot({})
    obj._add_mount("gs://bucket/dir", "/mnt/work")
    assert obj.config["mount"] == ["gs://bucket/dir:/mnt/work"]
    obj.config = Diot({"mount": "gr:/a:/a"})
    obj._add_mount("gs://b/c", "/c")
    assert obj.config["mount"] == ["gr:/a:/a", "gs://b/c:/c"]
