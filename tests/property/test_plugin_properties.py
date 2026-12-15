from __future__ import annotations

import asyncio
import json
import re
import sys
from argparse import Namespace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from argx import ArgumentParser, Namespace as ArgxNamespace
from hypothesis import given, settings, strategies as st
from panpath import PanPath
from simpleconf import Config

import pipen_cli_gbatch
from pipen_cli_gbatch import CliGbatchPlugin


def _toml_str(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def _make_plugin() -> CliGbatchPlugin:
    parser = ArgumentParser(prog="pipen")
    subparser = parser.add_command("gbatch", help="test")
    return CliGbatchPlugin(parser, subparser)


@given(
    default_val=st.text(alphabet="abcXYZ 0123_-é中", max_size=8),
    shared_default=st.text(alphabet="abcXYZ 0123_-é中", max_size=8),
    shared_profile=st.text(alphabet="abcXYZ 0123_-é中", max_size=8),
    profile_extra=st.text(alphabet="abcXYZ 0123_-é中", max_size=8),
    sp_default=st.text(alphabet="abcXYZ 0123_-é中", max_size=8),
    sp_profile=st.text(alphabet="abcXYZ 0123_-é中", max_size=8),
    profile=st.sampled_from(["dev", "prod", "run"]),
)
@settings(max_examples=50, deadline=None, database=None)
def test_profile_inherits_default_and_overrides(
    fresh_dir,
    default_val,
    shared_default,
    shared_profile,
    profile_extra,
    sp_default,
    sp_profile,
    profile,
):
    conf = fresh_dir("profile") / "conf.toml"
    conf.write_text(
        "[default]\n"
        f"only_default = {_toml_str(default_val)}\n"
        f"shared = {_toml_str(shared_default)}\n"
        "[default.scheduler_opts]\n"
        f"project = {_toml_str(sp_default)}\n"
        f"[{profile}]\n"
        f"only_profile = {_toml_str(profile_extra)}\n"
        f"shared = {_toml_str(shared_profile)}\n"
        f"[{profile}.scheduler_opts]\n"
        f"location = {_toml_str(sp_profile)}\n",
        encoding="utf-8",
    )
    defaults = asyncio.run(
        CliGbatchPlugin._get_defaults_from_config([str(conf)], profile)
    )
    assert defaults["only_default"] == default_val
    assert defaults["only_profile"] == profile_extra
    assert defaults["shared"] == shared_profile
    assert defaults["scheduler_opts"]["project"] == sp_default
    assert defaults["scheduler_opts"]["location"] == sp_profile


@given(
    commands=st.lists(
        st.text(alphabet="abcXYZ0123_- ./é", min_size=1, max_size=8),
        min_size=1,
        max_size=4,
    )
)
@settings(max_examples=50, deadline=None, database=None)
def test_profile_defaults_fill_list_options(commands):
    plugin = CliGbatchPlugin(MagicMock(), MagicMock())
    ns = ArgxNamespace(profile=None, command=["--", "cmd"], commands=[])
    defaults = {"scheduler_opts": {"commands": list(commands)}}
    with patch.object(
        CliGbatchPlugin,
        "_get_defaults_from_config",
        new=AsyncMock(return_value=defaults),
    ):
        parsed = asyncio.run(plugin.parse_args(ns, []))
    assert parsed.commands == commands


@given(
    profile_mount=st.one_of(
        st.from_regex(r"gs://bucket/[a-z0-9_/-]{1,8}", fullmatch=True),
        st.lists(
            st.from_regex(r"gs://bucket/[a-z0-9_/-]{1,8}", fullmatch=True),
            min_size=1,
            max_size=3,
        ),
    ),
    cli_mounts=st.lists(
        st.from_regex(r"/mnt/[a-z0-9_/-]{1,8}", fullmatch=True),
        min_size=1,
        max_size=3,
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_profile_mount_merge(fresh_dir, profile_mount, cli_mounts):
    conf = fresh_dir("mount") / "conf.toml"
    conf.write_text(
        "[myprofile.scheduler_opts]\n"
        f"mount = {json.dumps(profile_mount, ensure_ascii=False)}\n",
        encoding="utf-8",
    )
    plugin = _make_plugin()
    ns = ArgxNamespace(
        profile="myprofile",
        command=["--", "cmd"],
        mount=list(cli_mounts),
    )
    argv = (
        ["pipen", "gbatch", "--profile", "myprofile"]
        + [tok for m in cli_mounts for tok in ("--mount", m)]
        + ["--", "cmd"]
    )
    with (
        patch("pipen_cli_gbatch.plugins.CONFIG_FILES", [str(conf)]),
        patch.object(sys, "argv", argv),
    ):
        parsed = asyncio.run(plugin.parse_args(ns, []))
    expected = (
        [profile_mount]
        if isinstance(profile_mount, str)
        else list(profile_mount)
    ) + list(cli_mounts)
    assert parsed.mount == expected


@given(
    plain=st.booleans(),
    other_opts=st.dictionaries(
        st.from_regex(r"opt_[a-z0-9]{1,6}", fullmatch=True),
        st.one_of(
            st.integers(-100, 100),
            st.booleans(),
            st.text(alphabet="abcXYZ0123_-", max_size=6),
        ),
        max_size=3,
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_parse_args_plain_other_opts(plain, other_opts):
    plugin = CliGbatchPlugin(MagicMock(), MagicMock())
    ns = ArgxNamespace(profile=None, command=["--", "cmd"], plain=plain)
    defaults = {"scheduler_opts": {}, **other_opts}
    with patch.object(
        CliGbatchPlugin,
        "_get_defaults_from_config",
        new=AsyncMock(return_value=defaults),
    ):
        parsed = asyncio.run(plugin.parse_args(ns, []))
    if plain:
        assert not hasattr(parsed, "_other_opts")
    else:
        assert parsed._other_opts == other_opts


def test_cli_help_lists_options():
    argfile = (
        Path(pipen_cli_gbatch.__file__).parent / "daemon_args.toml"
    )
    args_def = Config.load(PanPath(argfile), loader="toml")
    flags = []
    for group in args_def.get("mutually_exclusive_groups", []):
        for arg in group.get("arguments", []):
            flags.extend(arg.get("flags", []))
    for group in args_def.get("groups", []):
        for arg in group.get("arguments", []):
            flags.extend(arg.get("flags", []))
    for arg in args_def.get("arguments", []):
        flags.extend(arg.get("flags", []))
    flags = [flag for flag in flags if flag.startswith("--")]
    assert flags

    plugin = _make_plugin()
    help_text = plugin.subparser.format_help()
    for flag in flags:
        assert flag in help_text


def test_cli_usage_mentions_command_placeholder():
    plugin = CliGbatchPlugin(MagicMock(), MagicMock())
    usage = plugin.subparser.usage
    assert "pipen gbatch" in usage
    assert re.search(r"--\s+<[^>]*command[^>]*>", usage)


def test_cli_no_args_prints_help_and_exits_zero():
    plugin = CliGbatchPlugin(MagicMock(), MagicMock())
    plugin.subparser.print_help = MagicMock()
    ns = Namespace(profile=None)
    with pytest.raises(SystemExit) as exc_info:
        asyncio.run(plugin.parse_args(ns, []))
    assert exc_info.value.code == 0
    plugin.subparser.print_help.assert_called_once_with()
