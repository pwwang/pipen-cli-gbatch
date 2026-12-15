from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import re
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from panpath import PanPath
from pipen.scheduler import GbatchScheduler
from slugify import slugify
from xqute import defaults as xqute_defaults

from pipen_cli_gbatch import (
    CliGbatchDaemonPlain,
    CliGbatchDaemonPipeline,
)
from pipen_cli_gbatch.mixin import mounted_to_cloud
from pipen_cli_gbatch.plugins import XquteCliGbatchPlugin


@given(
    bucket=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    name=st.from_regex(r"[A-Za-z][A-Za-z0-9_-]{1,8}", fullmatch=True),
    explicit_none=st.booleans(),
)
@settings(max_examples=50, deadline=None, database=None)
def test_pipeline_workdir_falls_back_to_command_arg(bucket, name, explicit_none):
    config = {"workdir": None} if explicit_none else {}
    command = [
        "cmd",
        "--name",
        name,
        "--workdir",
        f"gs://{bucket}/base",
        "--outdir",
        f"gs://{bucket}/out",
    ]
    daemon = CliGbatchDaemonPipeline(config, command)
    asyncio.run(daemon.handle_workdir())
    assert str(daemon.config["workdir"]) == f"gs://{bucket}/base/{name}"
    mounted_wd = (
        f"{GbatchScheduler.DEFAULT_MOUNTED_ROOT}/"
        f"{xqute_defaults.DEFAULT_WORKDIR_NAME}"
    )
    assert mounted_wd in daemon.command
    assert f"gs://{bucket}/base" not in daemon.command
    mounted_od = (
        f"{GbatchScheduler.DEFAULT_MOUNTED_ROOT}/"
        f"{xqute_defaults.DEFAULT_WORKDIR_NAME}-{name}-output"
    )
    assert f"gs://{bucket}/out:{mounted_od}" in daemon.config["mount"]
    assert mounted_od in daemon.command


@given(
    bucket=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    rel_path=st.lists(
        st.from_regex(r"[a-z][a-z0-9_-]{0,5}", fullmatch=True),
        min_size=1,
        max_size=3,
    ).map("/".join),
    has_workdir=st.booleans(),
)
@settings(max_examples=50, deadline=None, database=None)
def test_plain_workdir_with_mount_as_cwd(
    bucket, rel_path, has_workdir
):
    config = {"mount_as_cwd": f"gs://{bucket}/path"}
    if has_workdir:
        config["workdir"] = rel_path
    daemon = CliGbatchDaemonPlain(config, ["cmd"])
    asyncio.run(daemon.handle_workdir())
    expected = (
        rel_path
        if has_workdir
        else xqute_defaults.DEFAULT_WORKDIR_NAME
    )
    assert str(daemon.config["workdir"]) == expected

    bad = CliGbatchDaemonPlain({"workdir": rel_path}, ["cmd"])
    with pytest.raises(ValueError):
        asyncio.run(bad.handle_workdir())


@given(
    bucket=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    rootseg=st.from_regex(r"[a-z][a-z0-9_]{0,6}", fullmatch=True),
    rel_segs=st.lists(
        st.from_regex(r"[a-z0-9_-]{1,6}", fullmatch=True),
        max_size=3,
    ),
    work_segs=st.lists(
        st.from_regex(r"[a-z0-9_-]{1,6}", fullmatch=True),
        min_size=1,
        max_size=2,
    ),
    as_list=st.booleans(),
)
@settings(max_examples=50, deadline=None, database=None)
def test_mounted_to_cloud_resolves_paths_async(
    bucket, rootseg, rel_segs, work_segs, as_list
):
    mounted_root = str(GbatchScheduler.DEFAULT_MOUNTED_ROOT).rstrip("/")
    host = f"gs://{bucket}/data"
    mount_str = f"{host}:{mounted_root}/{rootseg}"
    mounts_spec = [mount_str] if as_list else mount_str

    local = PanPath(f"{mounted_root}/{rootseg}")
    for seg in rel_segs:
        local = local / seg
    result = asyncio.run(
        mounted_to_cloud(
            local,
            GbatchScheduler.DEFAULT_MOUNTED_ROOT,
            mounts_spec,
        )
    )
    expected = PanPath(host)
    for seg in rel_segs:
        expected = expected / seg
    assert str(result) == str(expected)

    outside = PanPath(f"{mounted_root}/other-{rootseg}") / "x"
    assert (
        asyncio.run(
            mounted_to_cloud(
                outside,
                GbatchScheduler.DEFAULT_MOUNTED_ROOT,
                mounts_spec,
            )
        )
        is None
    )

    workrel = "/".join(work_segs)
    daemon = CliGbatchDaemonPipeline(
        {"mount": mount_str, "cwd": str(local)},
        ["cmd"],
    )
    daemon.config["workdir"] = PanPath(workrel)
    got = asyncio.run(daemon.command_workdir())
    expected_wd = expected
    for seg in work_segs:
        expected_wd = expected_wd / seg
    assert str(got) == str(expected_wd)


@given(
    command=st.lists(
        st.text(alphabet="abcXYZ0123 _-./é中", max_size=6),
        min_size=1,
        max_size=4,
    ),
    kind=st.sampled_from(["absent", "none", "empty", "explicit"]),
    explicit=st.from_regex(
        r"[A-Za-z0-9][A-Za-z0-9 _-]{0,8}", fullmatch=True
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_plain_daemon_name_nonempty_stable(command, kind, explicit):
    if kind == "absent":
        config = {}
    elif kind == "none":
        config = {"name": None}
    elif kind == "empty":
        config = {"name": ""}
    else:
        config = {"name": explicit}
    daemon = CliGbatchDaemonPlain(config, list(command))
    name = daemon.daemon_name
    if kind == "explicit":
        assert name == explicit
    else:
        assert isinstance(name, str) and name
    assert daemon.config["name"] == name
    assert daemon.daemon_name == name


@given(
    bucket=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    name=st.from_regex(r"[A-Za-z][A-Za-z0-9_-]{1,8}", fullmatch=True),
)
@settings(max_examples=50, deadline=None, database=None)
def test_pipeline_log_path_includes_command_name(bucket, name):
    daemon = CliGbatchDaemonPipeline(
        {"workdir": f"gs://{bucket}/workdir"},
        [
            "cmd",
            "--name",
            name,
            "--outdir",
            f"gs://{bucket}/out",
        ],
    )
    asyncio.run(daemon.handle_workdir())
    expected_workdir = f"gs://{bucket}/workdir/{name}"
    assert str(daemon.config["workdir"]) == expected_workdir
    with (
        patch.object(daemon, "setup", AsyncMock()),
        patch.object(daemon, "_show_versions"),
        patch.object(daemon, "_show_scheduler_opts"),
        patch.object(daemon, "_run_wait", AsyncMock()) as m_wait,
    ):
        asyncio.run(daemon.run())
    stdout_file = m_wait.call_args.kwargs["stdout_file"]
    assert str(stdout_file) == f"{expected_workdir}/run-latest.log"


@given(
    name=st.builds(
        lambda head, tail: head + tail,
        st.from_regex(r"[A-Za-z0-9]{1,4}", fullmatch=True),
        st.text(alphabet=" _-./:@#!?é中", max_size=6),
    )
)
@settings(max_examples=50, deadline=None, database=None)
def test_jobname_prefix_sanitized_valid(name):
    pipeline = CliGbatchDaemonPipeline({}, ["cmd", "--name", name])
    p_prefix = asyncio.run(pipeline.jobname_prefix())
    assert re.fullmatch(r"[a-z0-9-]+", p_prefix)
    assert len(p_prefix) <= 48
    assert asyncio.run(pipeline.jobname_prefix()) == p_prefix

    plain = CliGbatchDaemonPlain({"name": name}, ["cmd"])
    d_prefix = asyncio.run(plain.jobname_prefix())
    assert re.fullmatch(r"[a-z0-9-]+", d_prefix)
    assert len(d_prefix) <= 48
    assert asyncio.run(plain.jobname_prefix()) == d_prefix


@given(
    name=st.builds(
        lambda length, tail: "n" + tail[:length],
        st.integers(min_value=1, max_value=120),
        st.text(
            alphabet="abcdefghijklmnopqrstuvwxyz0123456789-",
            min_size=120,
            max_size=120,
        ),
    )
)
@settings(max_examples=50, deadline=None, database=None)
def test_jobname_prefix_bounded_length_deterministic(name):
    slug = slugify(name).lstrip("-")
    if len(slug) > 34:
        hsh = hashlib.sha1(slug.encode("utf-8")).hexdigest()[:6]
        expected_p = f"pipen-gbatch-{slug[:28]}-{hsh}"
    else:
        expected_p = f"pipen-gbatch-{slug}"
    pipeline = CliGbatchDaemonPipeline({}, ["cmd", "--name", name])
    p_prefix = asyncio.run(pipeline.jobname_prefix())
    assert p_prefix == expected_p
    assert len(p_prefix) <= 48

    if len(slug) > 41:
        hsh = hashlib.sha1(slug.encode("utf-8")).hexdigest()[:6]
        expected_d = f"pipen-{slug[:35]}-{hsh}"
    else:
        expected_d = slug
    plain = CliGbatchDaemonPlain({"name": name}, ["cmd"])
    d_prefix = asyncio.run(plain.jobname_prefix())
    assert d_prefix == expected_d
    assert len(d_prefix) <= 48

    too_long = "a" * (49 + len(name) % 17)
    for cls in (CliGbatchDaemonPipeline, CliGbatchDaemonPlain):
        daemon = cls({"jobname_prefix": too_long}, ["cmd"])
        with pytest.raises(ValueError):
            asyncio.run(daemon.jobname_prefix())


@given(
    kind=st.sampled_from(["absent", "str", "list", "tuple", "set"]),
    existing=st.lists(
        st.from_regex(r"existing-[a-z0-9]{1,6}", fullmatch=True),
        max_size=3,
        unique=True,
    ),
    existing_str=st.from_regex(r"existing-[a-z0-9]{1,6}", fullmatch=True),
    source=st.from_regex(r"gs://bucket/[a-z0-9]{1,6}", fullmatch=True),
    target=st.from_regex(r"/mnt/[a-z0-9]{1,6}", fullmatch=True),
)
@settings(max_examples=50, deadline=None, database=None)
def test_add_mount_normalizes_mount_to_list(
    kind, existing, existing_str, source, target
):
    if kind == "absent":
        config = {}
    elif kind == "str":
        config = {"mount": existing_str}
    elif kind == "list":
        config = {"mount": list(existing)}
    elif kind == "tuple":
        config = {"mount": tuple(existing)}
    else:
        config = {"mount": set(existing)}
    original = config.get("mount")
    original_snapshot = (
        list(original) if isinstance(original, list) else original
    )
    daemon = CliGbatchDaemonPipeline(config, ["cmd"])
    daemon._add_mount(source, target)
    new_entry = f"{source}:{target}"
    mount = daemon.config["mount"]
    assert isinstance(mount, list)
    assert mount[-1] == new_entry
    if kind == "absent":
        assert mount == [new_entry]
    elif kind == "str":
        assert mount == [existing_str, new_entry]
    elif kind in ("list", "tuple"):
        assert mount == list(existing) + [new_entry]
    else:
        assert len(mount) == len(existing) + 1
        assert set(mount[:-1]) == set(existing)
    if original is not None:
        assert original == original_snapshot


@given(
    pairs=st.lists(
        st.tuples(
            st.from_regex(
                r"[A-Za-z_][A-Za-z0-9_-]{0,6}", fullmatch=True
            ),
            st.text(alphabet="abcXYZ0123 =_-é中", max_size=8),
        ),
        max_size=4,
    )
)
@settings(max_examples=50, deadline=None, database=None)
def test_labels_list_converted_to_dict(pairs):
    raw = [f"{key}={val}" for key, val in pairs]
    daemon = CliGbatchDaemonPipeline({"labels": raw}, ["cmd"])
    assert daemon.config.labels == dict(pairs)


@given(
    key=st.from_regex(r"[a-z][a-z0-9_]{0,8}", fullmatch=True),
    value=st.one_of(
        st.integers(-1000, 1000),
        st.booleans(),
        st.text(alphabet="abcXYZ0123 _-é中", max_size=10),
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_async_config_arg_resolution(fresh_dir, key, value):
    work = fresh_dir("config")
    conf = work / "conf.toml"
    if isinstance(value, bool):
        serialized = "true" if value else "false"
    elif isinstance(value, int):
        serialized = str(value)
    else:
        serialized = json.dumps(value, ensure_ascii=False)
    conf.write_text(f"{key} = {serialized}\n", encoding="utf-8")

    daemon = CliGbatchDaemonPipeline({}, ["cmd", f"@{conf}"])
    assert inspect.iscoroutinefunction(daemon._get_arg_from_command)
    got = asyncio.run(daemon._get_arg_from_command(key))
    assert got == value
    assert type(got) is type(value)

    missing = work / "missing.toml"
    daemon2 = CliGbatchDaemonPipeline({}, ["cmd", f"@{missing}"])
    with pytest.raises(FileNotFoundError):
        asyncio.run(daemon2._get_arg_from_command(key))


@given(
    envs=st.dictionaries(
        st.from_regex(r"[A-Za-z_][A-Za-z0-9_]{0,8}", fullmatch=True),
        st.text(alphabet="abcXYZ0123 _-=é中", max_size=10),
        max_size=4,
    ),
    command=st.lists(
        st.from_regex(r"[A-Za-z0-9_.-]{1,8}", fullmatch=True),
        min_size=1,
        max_size=4,
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_run_wait_passes_envs_to_feed(fresh_dir, envs, command):
    for cls in (CliGbatchDaemonPlain, CliGbatchDaemonPipeline):
        config = {"name": "daemon"}
        if cls is CliGbatchDaemonPipeline:
            config["workdir"] = PanPath(fresh_dir("envs"))
        daemon = cls(config, list(command))
        daemon.envs = dict(envs)
        job = MagicMock()
        xqute = MagicMock()
        xqute.scheduler.create_job = AsyncMock(return_value=job)
        xqute.scheduler.job_is_running = AsyncMock(return_value=False)
        xqute.feed = AsyncMock()
        xqute.run_until_complete = AsyncMock()
        with patch.object(
            daemon, "_get_xqute", AsyncMock(return_value=xqute)
        ):
            asyncio.run(daemon._run_wait())
        xqute.scheduler.create_job.assert_awaited_once_with(
            0, list(command), envs=envs
        )
        xqute.feed.assert_awaited_once_with(list(command), envs=envs)


@given(
    running=st.booleans(),
    command=st.lists(
        st.from_regex(r"[A-Za-z0-9_.-]{1,8}", fullmatch=True),
        min_size=1,
        max_size=4,
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_run_wait_handles_already_running(fresh_dir, running, command):
    for cls in (CliGbatchDaemonPlain, CliGbatchDaemonPipeline):
        config = {"name": "daemon"}
        if cls is CliGbatchDaemonPipeline:
            config["workdir"] = PanPath(fresh_dir("running"))
        daemon = cls(config, list(command))
        job = MagicMock()
        xqute = MagicMock()
        xqute.scheduler.create_job = AsyncMock(return_value=job)
        xqute.scheduler.job_is_running = AsyncMock(return_value=running)
        xqute.feed = AsyncMock()
        xqute.run_until_complete = AsyncMock()
        with (
            patch.object(
                daemon, "_get_xqute", AsyncMock(return_value=xqute)
            ),
            patch.object(
                daemon,
                "_run_nowait",
                new_callable=AsyncMock,
            ) as m_nowait,
        ):
            asyncio.run(daemon._run_wait())
        xqute.scheduler.create_job.assert_awaited_once_with(
            0, list(command), envs={}
        )
        if running:
            m_nowait.assert_awaited_once_with(xqute)
            xqute.feed.assert_not_awaited()
            xqute.run_until_complete.assert_not_awaited()
        else:
            xqute.feed.assert_awaited_once_with(
                list(command), envs={}
            )
            xqute.run_until_complete.assert_awaited_once()
            m_nowait.assert_not_awaited()


@given(
    name=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    initial_jid=st.one_of(
        st.none(),
        st.text(alphabet="abcXYZ0123_-", max_size=8),
    ),
    after_jid=st.text(
        alphabet="abcXYZ0123_-", min_size=1, max_size=8
    ),
)
@settings(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_run_nowait_refetches_missing_jid(
    fresh_dir, name, initial_jid, after_jid, caplog
):
    work = fresh_dir("jid") / name
    daemon = CliGbatchDaemonPlain({"name": name}, ["cmd"])
    job = MagicMock()
    if initial_jid is None:
        job.get_jid = AsyncMock(side_effect=[None, after_jid])
    else:
        job.get_jid = AsyncMock(side_effect=[initial_jid])
    xqute = MagicMock()
    xqute.scheduler.workdir = PanPath(work)
    xqute.scheduler.location = "us-central1"
    xqute.scheduler.create_job = AsyncMock(return_value=job)
    xqute.scheduler.job_is_running = AsyncMock(return_value=False)
    xqute.scheduler.submit_job_and_update_status = AsyncMock()
    xqute.plugin_context = MagicMock()
    caplog.clear()
    with patch.object(
        daemon, "_get_xqute", AsyncMock(return_value=xqute)
    ):
        asyncio.run(daemon._run_nowait())
    expected = after_jid if initial_jid is None else initial_jid
    assert f"Job is running in a detached mode: {expected}" in caplog.text
    assert job.get_jid.await_count == (
        2 if initial_jid is None else 1
    )
    xqute.scheduler.submit_job_and_update_status.assert_awaited_once()


@given(
    bucket=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    name=st.from_regex(r"[a-z][a-z0-9-]{1,8}", fullmatch=True),
    jid=st.from_regex(r"[a-z0-9-]{1,10}", fullmatch=True),
)
@settings(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_run_nowait_prints_view_logs_guidance(
    bucket, name, jid, caplog
):
    daemon = CliGbatchDaemonPlain({"name": name}, ["cmd"])
    job = MagicMock()
    job.get_jid = AsyncMock(return_value=jid)
    scheduler_workdir = PanPath(f"gs://{bucket}/workdir/{name}")
    xqute = MagicMock()
    xqute.scheduler.workdir = scheduler_workdir
    xqute.scheduler.location = "us-central1"
    xqute.scheduler.create_job = AsyncMock(return_value=job)
    xqute.scheduler.job_is_running = AsyncMock(return_value=False)
    xqute.scheduler.submit_job_and_update_status = AsyncMock()
    xqute.plugin_context = MagicMock()
    caplog.clear()
    with patch.object(
        daemon, "_get_xqute", AsyncMock(return_value=xqute)
    ):
        asyncio.run(daemon._run_nowait())
    text = caplog.text
    resolved = scheduler_workdir.parent
    for mode in ("all", "stdout", "stderr"):
        assert f"--view-logs {mode}" in text
        assert f"--name {name}" in text
        assert f"--workdir {resolved}" in text
    assert "both stdout and stderr" in text
    assert "stdout only" in text
    assert "stderr only" in text


@given(
    preexists=st.booleans(),
    content=st.text(
        alphabet="abcXYZ0123 _-é中", min_size=1, max_size=20
    ),
)
@settings(max_examples=50, deadline=None, database=None)
def test_pipeline_run_wait_unlinks_stale_log(fresh_dir, preexists, content):
    workdir = fresh_dir("unlink")
    log_path = Path(workdir) / "run-latest.log"
    if preexists:
        log_path.write_text(content, encoding="utf-8")
    daemon = CliGbatchDaemonPipeline(
        {"workdir": PanPath(workdir), "name": "daemon"},
        ["cmd"],
    )
    job = MagicMock()
    xqute = MagicMock()
    xqute.scheduler.create_job = AsyncMock(return_value=job)
    xqute.scheduler.job_is_running = AsyncMock(return_value=False)
    seen = {}

    async def _feed(cmd, envs=None):
        seen["exists"] = log_path.exists()
        seen["content"] = (
            log_path.read_text(encoding="utf-8")
            if log_path.exists()
            else None
        )

    xqute.feed = AsyncMock(side_effect=_feed)
    xqute.run_until_complete = AsyncMock()
    with patch.object(
        daemon, "_get_xqute", AsyncMock(return_value=xqute)
    ):
        asyncio.run(daemon._run_wait())
    assert seen["exists"] is False
    assert not log_path.exists()
    xqute.feed.assert_awaited_once_with(["cmd"], envs={})


@given(
    mode=st.sampled_from(["existing", "delayed", "never", "symlink"]),
    delay=st.integers(min_value=1, max_value=20),
    token=st.from_regex(r"[A-Za-z0-9_-]{1,8}", fullmatch=True),
)
@settings(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_plugin_waits_for_running_log_file(
    fresh_dir, mode, delay, token, caplog
):
    work = fresh_dir("waitlogs")
    scheduler = MagicMock()
    scheduler.workdir = PanPath(work)
    job = MagicMock()
    expected_stdout = str(PanPath(work) / "0" / "job.stdout")
    expected_stderr = str(PanPath(work) / "0" / "job.stderr")
    caplog.clear()

    if mode == "existing":
        target = work / f"{token}.stdout"
        target.write_text("x\n", encoding="utf-8")
        plugin = XquteCliGbatchPlugin(stdout_file=PanPath(target))
        asyncio.run(plugin.on_job_started(scheduler, job))
        assert str(plugin.stdout_populator.logfile) == str(target)
    elif mode == "symlink":
        target = work / "real.stdout"
        target.write_text("x\n", encoding="utf-8")
        link = work / f"{token}.link"
        link.symlink_to(target)
        plugin = XquteCliGbatchPlugin(stdout_file=PanPath(link))
        asyncio.run(plugin.on_job_started(scheduler, job))
        assert str(plugin.stdout_populator.logfile) == str(target)
    elif mode == "delayed":
        target = work / f"{token}.stdout"
        plugin = XquteCliGbatchPlugin(stdout_file=PanPath(target))
        calls = []

        def _create(*args, **kwargs):
            calls.append(1)
            if len(calls) == delay:
                target.write_text("x\n", encoding="utf-8")

        with patch(
            "asyncio.sleep",
            new_callable=AsyncMock,
            side_effect=_create,
        ) as m_sleep:
            asyncio.run(plugin.on_job_started(scheduler, job))
        assert str(plugin.stdout_populator.logfile) == str(target)
        assert m_sleep.await_count == delay
        assert "Found the running logs" in caplog.text
    else:
        target = work / f"{token}.stdout"
        plugin = XquteCliGbatchPlugin(stdout_file=PanPath(target))
        with patch("asyncio.sleep", new_callable=AsyncMock) as m_sleep:
            asyncio.run(plugin.on_job_started(scheduler, job))
        assert str(plugin.stdout_populator.logfile) == expected_stdout
        assert m_sleep.await_count == 20
        assert "Still not found" in caplog.text
    assert str(plugin.stderr_populator.logfile) == expected_stderr


@given(
    has_stdout=st.booleans(),
    has_stderr=st.booleans(),
    residue=st.text(
        alphabet="abcXYZ0123 _-é中", min_size=1, max_size=10
    ),
)
@settings(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_plugin_guards_none_poplulators(
    fresh_dir, has_stdout, has_stderr, residue, caplog
):
    plugin = XquteCliGbatchPlugin()
    if has_stdout:
        plugin.stdout_populator.residue = residue.encode("utf-8")
    else:
        plugin.stdout_populator = None
    if has_stderr:
        plugin.stderr_populator.residue = residue.encode("utf-8")
    else:
        plugin.stderr_populator = None
    caplog.clear()
    plugin._clear_residues()
    if has_stdout:
        assert plugin.stdout_populator.residue == ""
        assert f"/STDOUT {residue}" in caplog.text
    else:
        assert "/STDOUT" not in caplog.text
    if has_stderr:
        assert plugin.stderr_populator.residue == ""
        assert f"/STDERR {residue}" in caplog.text
    else:
        assert "/STDERR" not in caplog.text

    work = fresh_dir("pops")
    plugin2 = XquteCliGbatchPlugin()
    if has_stdout:
        out_file = work / "job.stdout"
        out_file.write_text("out\n", encoding="utf-8")
        plugin2.stdout_populator.logfile = PanPath(out_file)
    else:
        plugin2.stdout_populator = None
    if has_stderr:
        err_file = work / "job.stderr"
        err_file.write_text("err\n", encoding="utf-8")
        plugin2.stderr_populator.logfile = PanPath(err_file)
    else:
        plugin2.stderr_populator = None
    scheduler = MagicMock()
    job = MagicMock()
    caplog.clear()
    asyncio.run(plugin2.on_job_polling(scheduler, job, 0))
    if has_stdout:
        assert "/STDOUT out" in caplog.text
        assert plugin2.stdout_populator.counter == 1
    else:
        assert "/STDOUT" not in caplog.text
    if has_stderr:
        assert "/STDERR err" in caplog.text
        assert plugin2.stderr_populator.counter == 1
    else:
        assert "/STDERR" not in caplog.text


@given(
    text=st.text(
        alphabet="abcXYZ0123 _-é中", min_size=1, max_size=16
    )
)
@settings(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_log_residues_decoded_before_printing(
    fresh_dir, text, caplog, capsys
):
    plugin = XquteCliGbatchPlugin()
    plugin.stdout_populator.residue = text.encode("utf-8")
    plugin.stderr_populator.residue = text.encode("utf-8")
    caplog.clear()
    plugin._clear_residues()
    assert f"/STDOUT {text}" in caplog.text
    assert f"/STDERR {text}" in caplog.text
    assert "b'" not in caplog.text
    assert plugin.stdout_populator.residue == ""
    assert plugin.stderr_populator.residue == ""

    work = fresh_dir("decode")
    name = "MyName"
    target = work / name / "0"
    target.mkdir(parents=True)
    (target / "job.stdout").write_text(text, encoding="utf-8")
    daemon = CliGbatchDaemonPlain(
        {"workdir": str(work), "name": name, "view_logs": "stdout"},
        ["cmd"],
    )
    capsys.readouterr()
    with patch("asyncio.sleep", side_effect=KeyboardInterrupt):
        with pytest.raises(SystemExit) as exc_info:
            asyncio.run(daemon._run_view_logs())
    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    assert text in out
    assert "b'" not in out
    assert "/STDOUT" not in out


@given(
    mode=st.sampled_from(["stdout", "stderr", "all"]),
    out_lines=st.lists(
        st.builds(
            lambda suffix: "OUT-" + suffix,
            st.text(
                alphabet="abcXYZ0123 _-é中", min_size=1, max_size=10
            ),
        ),
        min_size=1,
        max_size=3,
    ),
    err_lines=st.lists(
        st.builds(
            lambda suffix: "ERR-" + suffix,
            st.text(
                alphabet="abcXYZ0123 _-é中", min_size=1, max_size=10
            ),
        ),
        min_size=1,
        max_size=3,
    ),
)
@settings(
    max_examples=50,
    deadline=None,
    database=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
def test_view_logs_actions_select_streams(
    fresh_dir, mode, out_lines, err_lines, capsys
):
    work = fresh_dir("view")
    name = "MyName"
    target = work / name / "0"
    target.mkdir(parents=True)
    (target / "job.stdout").write_text(
        "\n".join(out_lines) + "\n", encoding="utf-8"
    )
    (target / "job.stderr").write_text(
        "\n".join(err_lines) + "\n", encoding="utf-8"
    )
    daemon = CliGbatchDaemonPlain(
        {"workdir": str(work), "name": name, "view_logs": mode},
        ["cmd"],
    )
    capsys.readouterr()
    with patch("asyncio.sleep", side_effect=KeyboardInterrupt):
        with pytest.raises(SystemExit) as exc_info:
            asyncio.run(daemon._run_view_logs())
    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    if mode == "stdout":
        for line in out_lines:
            assert line in out
        for line in err_lines:
            assert line not in out
        assert "/STDOUT" not in out
        assert "/STDERR" not in out
    elif mode == "stderr":
        for line in err_lines:
            assert line in out
        for line in out_lines:
            assert line not in out
        assert "/STDOUT" not in out
        assert "/STDERR" not in out
    else:
        for line in out_lines:
            assert f"/STDOUT {line}" in out
        for line in err_lines:
            assert f"/STDERR {line}" in out


@given(
    token=st.from_regex(r"[A-Za-z0-9_-]{1,10}", fullmatch=True)
)
@settings(max_examples=50, deadline=None, database=None)
def test_plugin_sets_log_paths_on_job_start(fresh_dir, token):
    work = fresh_dir("jobstart") / token
    scheduler = MagicMock()
    scheduler.workdir = PanPath(work)
    job = MagicMock()
    plugin = XquteCliGbatchPlugin(stdout_file=None)
    asyncio.run(plugin.on_job_started(scheduler, job))
    assert (
        str(plugin.stdout_populator.logfile)
        == str(PanPath(work) / "0" / "job.stdout")
    )
    assert (
        str(plugin.stderr_populator.logfile)
        == str(PanPath(work) / "0" / "job.stderr")
    )


@given(
    mode=st.sampled_from(["stdout", "stderr", "all"]),
    name=st.from_regex(r"[A-Za-z][A-Za-z0-9_-]{0,8}", fullmatch=True),
)
@settings(max_examples=50, deadline=None, database=None)
def test_view_logs_bypasses_command_name_and_outdir_setup(mode, name):
    """view_logs daemons do not require --name or --outdir during setup (f87cd29e)."""
    daemon = CliGbatchDaemonPipeline(
        {"mount_as_cwd": f"gs://bucket/{name}", "name": name, "view_logs": mode},
        ["gbatch-pipeline", "cmd"],
    )
    assert asyncio.run(daemon.command_name()) == ""
    before = list(daemon.command)
    asyncio.run(daemon._handle_outdir())
    assert daemon.command == before
