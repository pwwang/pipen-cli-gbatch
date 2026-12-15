# pipen-cli-gbatch property-test mapping

- Repo: pipen-cli-gbatch
- Branch: property-tests
- Base: origin/master
- Command: `/home/pwwang/github/pipen-cli-gbatch/.venv/bin/python -m pytest tests/property -p no:cacheprovider -o addopts="" -q`
- Tests: 27

## Tests

### `tests/property/test_plugin_properties.py::test_profile_inherits_default_and_overrides`

- Invariant: Named profile configuration inherits base default-profile values with profile keys overriding default keys, recursively merging scheduler_opts.
- Primary fix: `96729c03db73b11bbd0cb5bec24a75c2de006271` (2025-11-21 - fix: allow to inherit from default profile for other running profiles in config files)
- Pre-fix buggy behaviour the test should expose: Pre-fix, defaults from the base/default profile were not inherited when loading a named profile from config files.
- Related commits:
  - `96729c03db73b11bbd0cb5bec24a75c2de006271` (2025-11-21 - fix: allow to inherit from default profile for other running profiles in config files)

### `tests/property/test_plugin_properties.py::test_profile_defaults_fill_list_options`

- Invariant: Profile scheduler defaults fill list-valued options whose argparse default is empty when the option was not supplied on the command line.
- Primary fix: `91c3480cd86b817425b0ee0242e5c6b8018fcf1e` (2025-09-26 - fix: improve validation for parsed command options to make sure options like list to get updated)
- Pre-fix buggy behaviour the test should expose: Pre-fix, profile defaults were skipped whenever argparse produced a non-None default such as an empty list, so list options stayed empty.
- Related commits:
  - `91c3480cd86b817425b0ee0242e5c6b8018fcf1e` (2025-09-26 - fix: improve validation for parsed command options to make sure options like list to get updated)

### `tests/property/test_plugin_properties.py::test_profile_mount_merge`

- Invariant: When both profile and CLI provide mounts, the resolved mount list contains profile mounts followed by CLI mounts with none lost.
- Primary fix: `76d9dbe77d723d264c91ec7fb14c3f2a4832f941` (2025-09-26 - fix: append mount when it is already set in profile)
- Pre-fix buggy behaviour the test should expose: Pre-fix, a mount configured in a profile was not appended to command-line mounts.
- Related commits:
  - `76d9dbe77d723d264c91ec7fb14c3f2a4832f941` (2025-09-26 - fix: append mount when it is already set in profile)

### `tests/property/test_plugin_properties.py::test_parse_args_plain_other_opts`

- Invariant: parse_args attaches _other_opts only to non-plain invocations, never leaving daemon-only options on plain command namespaces.
- Primary fix: `a722ca1db5c2944b51050ded95182e40cd56a91e` (2026-08-10 - fix: conditionally set _other_opts in CliGbatchPlugin based on plain attribute)
- Pre-fix buggy behaviour the test should expose: Pre-fix, _other_opts was attached even when plain was set, leaking daemon-only options to plain commands.
- Related commits:
  - `a722ca1db5c2944b51050ded95182e40cd56a91e` (2026-08-10 - fix: conditionally set _other_opts in CliGbatchPlugin based on plain attribute)

### `tests/property/test_plugin_properties.py::test_cli_help_lists_options`

- Invariant: Every option flag defined in daemon_args.toml is surfaced in the generated CLI help text.
- Primary fix: `81522c8f0f8c92eb16561dd6741fa3ca2531c834` (2026-06-11 - fix: fix --help not printing the options)
- Pre-fix buggy behaviour the test should expose: Pre-fix, --help omitted options defined in daemon_args.toml.
- Related commits:
  - `81522c8f0f8c92eb16561dd6741fa3ca2531c834` (2026-06-11 - fix: fix --help not printing the options)

### `tests/property/test_plugin_properties.py::test_cli_usage_mentions_command_placeholder`

- Invariant: The CLI usage string advertises that the command to run must follow '--' as a placeholder.
- Primary fix: `42136793ac5cb4edc2d976297438ae4f831fab3c` (2026-06-11 - fix: update usage message for pipen gbatch command)
- Pre-fix buggy behaviour the test should expose: Pre-fix, the usage string did not show that the command must follow '--'.
- Related commits:
  - `42136793ac5cb4edc2d976297438ae4f831fab3c` (2026-06-11 - fix: update usage message for pipen gbatch command)

### `tests/property/test_plugin_properties.py::test_cli_no_args_prints_help_and_exits_zero`

- Invariant: Invoking the CLI with no command attribute prints the subparser help once and exits with status 0.
- Primary fix: `6bdebbe81d461c247c9226c9fdf8b4f921ec582d` (2026-06-11 - fix: add help message and exit for pipen gbatch with no arguments)
- Pre-fix buggy behaviour the test should expose: Pre-fix, invoking pipen gbatch with no arguments did not print help and exit with status 0.
- Related commits:
  - `6bdebbe81d461c247c9226c9fdf8b4f921ec582d` (2026-06-11 - fix: add help message and exit for pipen gbatch with no arguments)
  - `c7479ac44f3af3ad8b9dc6253e546cb59f668103` (2026-06-11 - fix: update help message display for pipen gbatch with no arguments)

### `tests/property/test_daemon_properties.py::test_pipeline_workdir_falls_back_to_command_arg`

- Invariant: Pipeline workdir handling falls back from missing or None config workdir to the command's --workdir argument and derives config workdir as base/name with mounted paths in the command.
- Primary fix: `82c44c43334be7a9bee307e40c4ad066bc62ca6c` (2025-09-02 - fix: improve workdir handling in CliGbatchDaemon)
- Pre-fix buggy behaviour the test should expose: Pre-fix, workdir handling failed when config omitted workdir or held None instead of falling back to the command's --workdir and command workdir.
- Related commits:
  - `82c44c43334be7a9bee307e40c4ad066bc62ca6c` (2025-09-02 - fix: improve workdir handling in CliGbatchDaemon)
  - `89e0ac06217a8afdc9e83258a6ac62604b8907b6` (2025-10-01 - tests: fix tests (0.0.6))

### `tests/property/test_daemon_properties.py::test_plain_workdir_with_mount_as_cwd`

- Invariant: Plain daemon workdir handling accepts relative workdirs when mount_as_cwd is set (defaulting to the default workdir name) and rejects relative workdirs without mount_as_cwd or cwd.
- Primary fix: `52114fe131c05ec9ee45124a0874c6b11faf6191` (2025-10-03 - fix: fix workdir with mount_as_cwd for plain commands)
- Pre-fix buggy behaviour the test should expose: Pre-fix, plain-command workdir handling rejected a relative workdir even when mount_as_cwd was set.
- Related commits:
  - `52114fe131c05ec9ee45124a0874c6b11faf6191` (2025-10-03 - fix: fix workdir with mount_as_cwd for plain commands)

### `tests/property/test_daemon_properties.py::test_mounted_to_cloud_resolves_paths_async`

- Invariant: mounted_to_cloud is awaitable, maps local paths under a mount target to host-relative cloud paths, returns None outside mounts, and drives command_workdir resolution.
- Primary fix: `496db1ec3735dd54070d6289597f4a180ca7a6d6` (2026-08-11 - fix: update workdir handling and refactor mounted_to_cloud for async support)
- Pre-fix buggy behaviour the test should expose: Pre-fix, mounted_to_cloud was not awaitable for async workdir resolution and workdir handling could not use the async mount mapping.
- Related commits:
  - `496db1ec3735dd54070d6289597f4a180ca7a6d6` (2026-08-11 - fix: update workdir handling and refactor mounted_to_cloud for async support)

### `tests/property/test_daemon_properties.py::test_plain_daemon_name_nonempty_stable`

- Invariant: A plain daemon's name is always a non-empty string stored back in config, preserved when explicitly provided and deterministically derived when absent or falsy.
- Primary fix: `150556fa13f50d24cb5bdd33efd807c3e244d62a` (2025-09-26 - fix: ensure config name is set correctly for plain commands)
- Pre-fix buggy behaviour the test should expose: Pre-fix, an empty or missing name in config for plain commands was not replaced with a non-empty derived daemon name stored back in config.
- Related commits:
  - `150556fa13f50d24cb5bdd33efd807c3e244d62a` (2025-09-26 - fix: ensure config name is set correctly for plain commands)

### `tests/property/test_daemon_properties.py::test_pipeline_log_path_includes_command_name`

- Invariant: Pipeline workdir derives a per-command-name directory and the run-latest.log path passed to run modes includes that command name.
- Primary fix: `b6f0626f0e418c7a32c146db22e639062492110c` (2026-08-08 - fix: update log file path to include command name)
- Pre-fix buggy behaviour the test should expose: Pre-fix, the pipeline run stdout log path did not include the command name directory.
- Related commits:
  - `b6f0626f0e418c7a32c146db22e639062492110c` (2026-08-08 - fix: update log file path to include command name)

### `tests/property/test_daemon_properties.py::test_jobname_prefix_sanitized_valid`

- Invariant: Generated jobname prefixes are sanitized for arbitrary names into lowercase alphanumerics and hyphens no longer than 48 characters and are deterministic.
- Primary fix: `4ac9a17de7bfe524c59c0a806778a6fc779f5ad1` (2026-08-08 - fix: sanitize job name prefix by replacing invalid characters)
- Pre-fix buggy behaviour the test should expose: Pre-fix, generated jobname prefixes did not sanitize invalid characters such as uppercase, underscores or punctuation, producing invalid prefixes.
- Related commits:
  - `4ac9a17de7bfe524c59c0a806778a6fc779f5ad1` (2026-08-08 - fix: sanitize job name prefix by replacing invalid characters)

### `tests/property/test_daemon_properties.py::test_jobname_prefix_bounded_length_deterministic`

- Invariant: Generated jobname prefixes for arbitrarily long names are deterministically truncated with a sha1 suffix to at most 48 characters, while overlong explicit prefixes are rejected.
- Primary fix: `6c9a7a9a212394cbd64d1703a8777eaf75d5ade5` (2026-01-14 - fix: enhance job name handling to make sure it is within length of 48 (required by google batch))
- Pre-fix buggy behaviour the test should expose: Pre-fix, long command names produced jobname prefixes longer than 48 characters and plain-mode prefix truncation format was inconsistent.
- Related commits:
  - `6c9a7a9a212394cbd64d1703a8777eaf75d5ade5` (2026-01-14 - fix: enhance job name handling to make sure it is within length of 48 (required by google batch))
  - `fbb537c4faa7df157e33257c1f9302d0c1e0c3d6` (2026-08-10 - fix: update jobname prefix regex in test for CliGbatchDaemonPlain)

### `tests/property/test_daemon_properties.py::test_add_mount_normalizes_mount_to_list`

- Invariant: _add_mount normalizes any existing mount representation to a new list preserving all existing entries and appending the new source:target entry without mutating the original collection.
- Primary fix: `53ca5602e6e472dc39e28ee0f5c1639ff42320dc` (2025-10-16 - fix: ensure mount is a list before appending source and target)
- Pre-fix buggy behaviour the test should expose: Pre-fix, _add_mount failed or misbehaved when the existing mount was a string, tuple or set rather than a list, instead of normalizing and preserving entries.
- Related commits:
  - `53ca5602e6e472dc39e28ee0f5c1639ff42320dc` (2025-10-16 - fix: ensure mount is a list before appending source and target)

### `tests/property/test_daemon_properties.py::test_labels_list_converted_to_dict`

- Invariant: A list of key=value label strings in config is converted to a dict preserving keys and values containing '=' with later duplicates winning.
- Primary fix: `2d7c2c90c748e2b86558ef39879c561cefc3f368` (2025-09-02 - fix: enhance label handling in CliGbatchDaemon)
- Pre-fix buggy behaviour the test should expose: Pre-fix, labels supplied as a list of key=value strings were left as a list instead of being converted to a mapping.
- Related commits:
  - `2d7c2c90c748e2b86558ef39879c561cefc3f368` (2025-09-02 - fix: enhance label handling in CliGbatchDaemon)

### `tests/property/test_daemon_properties.py::test_async_config_arg_resolution`

- Invariant: Async config-file argument resolution returns typed scalar values from @file configs and raises FileNotFoundError for missing config files.
- Primary fix: `ee09ab1184b51cf08b9208d04d17edd88ab54007` (2026-02-24 - fix: update config loading method to use async loading)
- Pre-fix buggy behaviour the test should expose: Pre-fix, config-file argument resolution was not awaitable and did not use async config loading.
- Related commits:
  - `ee09ab1184b51cf08b9208d04d17edd88ab54007` (2026-02-24 - fix: update config loading method to use async loading)

### `tests/property/test_daemon_properties.py::test_run_wait_passes_envs_to_feed`

- Invariant: Environment mappings are passed unchanged to both scheduler job creation and xqute.feed for wait-mode execution.
- Primary fix: `cc68ecc961ae66f1e650945bd627e187b3112a05` (2026-04-22 - fix: pass environment variables to xqute.feed in CliGbatchDaemon)
- Pre-fix buggy behaviour the test should expose: Pre-fix, environment variables were not passed to xqute.feed, so the command did not receive them.
- Related commits:
  - `cc68ecc961ae66f1e650945bd627e187b3112a05` (2026-04-22 - fix: pass environment variables to xqute.feed in CliGbatchDaemon)

### `tests/property/test_daemon_properties.py::test_run_wait_handles_already_running`

- Invariant: When a job is already running, _run_wait attaches via _run_nowait and skips feed/run_until_complete; otherwise it feeds and runs to completion.
- Primary fix: `db3fbf445add7f19ce8d4ed505778f4a1daae67f` (2026-02-17 - fix: handle case when job is already running)
- Pre-fix buggy behaviour the test should expose: Pre-fix, _run_wait did not detect an already-running job and would feed/run it again instead of attaching to the running job.
- Related commits:
  - `db3fbf445add7f19ce8d4ed505778f4a1daae67f` (2026-02-17 - fix: handle case when job is already running)

### `tests/property/test_daemon_properties.py::test_run_nowait_refetches_missing_jid`

- Invariant: In detached mode a None job id is refetched after submission, while a non-None id is kept, and the resolved id is logged.
- Primary fix: `9bb49cbec2d4e036638b13d376e32f687d80d175` (2026-06-11 - fix: retrieve job ID if not provided when submitting job in detached mode)
- Pre-fix buggy behaviour the test should expose: Pre-fix, a missing job id returned before submission was not refetched after submission, so None was logged.
- Related commits:
  - `9bb49cbec2d4e036638b13d376e32f687d80d175` (2026-06-11 - fix: retrieve job ID if not provided when submitting job in detached mode)

### `tests/property/test_daemon_properties.py::test_run_nowait_prints_view_logs_guidance`

- Invariant: Detached-mode guidance logs view-logs commands for all, stdout, and stderr streams with the daemon name and resolved workdir.
- Primary fix: `a160cebb129a56d6c4ade53d1bfea4440d1c3903` (2026-05-19 - fix: update log messages to clarify stdout and stderr usage in CliGbatchDaemon)
- Pre-fix buggy behaviour the test should expose: Pre-fix, nowait log guidance did not clearly list all, stdout-only and stderr-only view-logs commands.
- Related commits:
  - `a160cebb129a56d6c4ade53d1bfea4440d1c3903` (2026-05-19 - fix: update log messages to clarify stdout and stderr usage in CliGbatchDaemon)

### `tests/property/test_daemon_properties.py::test_pipeline_run_wait_unlinks_stale_log`

- Invariant: Pipeline wait mode removes any pre-existing run-latest.log in the command workdir before feeding the job, and tolerates its absence.
- Primary fix: `5e36e458ac712a788dbe24ad183dc168f507dfb9` (2025-10-21 - fix: remove existing stdout log file (run-latest.log) before creating a new one)
- Pre-fix buggy behaviour the test should expose: Pre-fix, an existing run-latest.log was not unlinked before creating the new run output.
- Related commits:
  - `5e36e458ac712a788dbe24ad183dc168f507dfb9` (2025-10-21 - fix: remove existing stdout log file (run-latest.log) before creating a new one)

### `tests/property/test_daemon_properties.py::test_plugin_waits_for_running_log_file`

- Invariant: The logging plugin waits for a provided stdout file to appear, resolves symlinks, and falls back to scheduler job logs after the wait limit.
- Primary fix: `7330ebead19ca572b8acb6232829e313f645ce88` (2025-10-16 - fix: improve waiting for running logs)
- Pre-fix buggy behaviour the test should expose: Pre-fix, a missing running-log file was not waited for, so later-created logs were not picked up and fallback behavior was weaker.
- Related commits:
  - `7330ebead19ca572b8acb6232829e313f645ce88` (2025-10-16 - fix: improve waiting for running logs)

### `tests/property/test_daemon_properties.py::test_plugin_guards_none_poplulators`

- Invariant: Plugin residue clearing and polling tolerate None stdout/stderr populators while still processing the remaining populator.
- Primary fix: `6bccd469f374cce8c72386037e00cae570760172` (2025-09-30 - fix: add checks for stdout and stderr populators before accessing residues)
- Pre-fix buggy behaviour the test should expose: Pre-fix, accessing residues or polling with a None stdout or stderr populator raised AttributeError.
- Related commits:
  - `6bccd469f374cce8c72386037e00cae570760172` (2025-09-30 - fix: add checks for stdout and stderr populators before accessing residues)

### `tests/property/test_daemon_properties.py::test_log_residues_decoded_before_printing`

- Invariant: Log residues are decoded from bytes to text before printing in both daemon view-logs and plugin residue clearing.
- Primary fix: `b5df7f7df74d2cf12409bbdc898e9568f202a53a` (2026-08-10 - fix: decode log residues before printing in CliGbatchDaemon and XquteCliGbatchPlugin)
- Pre-fix buggy behaviour the test should expose: Pre-fix, bytes log residues were printed as bytes repr (b'...') instead of decoded text in daemon view-logs and plugin residue clearing.
- Related commits:
  - `b5df7f7df74d2cf12409bbdc898e9568f202a53a` (2026-08-10 - fix: decode log residues before printing in CliGbatchDaemon and XquteCliGbatchPlugin)

### `tests/property/test_daemon_properties.py::test_view_logs_bypasses_command_name_and_outdir_setup`

- Invariant: When view_logs is set, a daemon has no command name requirement and skips outdir/workdir setup, for every stream mode.
- Primary fix: `f87cd29ea836d22c7d4fd119ef8321eea2314d13` (2026-11-02 - fix: fix --view-logs action)
- Pre-fix buggy behaviour the test should expose: Pre-fix, command_name() required --name (or config name) and _handle_outdir() ran for view_logs daemons, so viewing logs failed unless a command/outdir was configured.
- Related commits:
  - `f87cd29ea836d22c7d4fd119ef8321eea2314d13` (2026-11-02 - fix: fix --view-logs action)

### `tests/property/test_daemon_properties.py::test_plugin_sets_log_paths_on_job_start`

- Invariant: Job start initializes stdout/stderr log file paths to scheduler workdir job.stdout/job.stderr when no custom stdout file is supplied.
- Primary fix: `f46fa3cb1d7eb54467deb77543e30d2da1cab11a` (2025-09-02 - fix: add job initialization handling in XquteCliGbatchPlugin)
- Pre-fix buggy behaviour the test should expose: Pre-fix, log file paths were not initialized during job initialization/start when no explicit stdout file was supplied, leaving them unset.
- Related commits:
  - `f46fa3cb1d7eb54467deb77543e30d2da1cab11a` (2025-09-02 - fix: add job initialization handling in XquteCliGbatchPlugin)

## Per-commit mapping

| SHA | Date | Module | Subject | Test nodeid or reason |
| --- | --- | --- | --- | --- |
| `10e6290a9d11a17014898a676f3a33e66e600ac6` | 2026-12-06 | - | fix: default --gcloud to None | CLI args template only - default --gcloud change in daemon_args.toml |
| `f87cd29ea836d22c7d4fd119ef8321eea2314d13` | 2026-11-02 | pipen_cli_gbatch/daemons.py | fix: fix --view-logs action | tests/property/test_daemon_properties.py::test_view_logs_bypasses_command_name_and_outdir_setup |
| `496db1ec3735dd54070d6289597f4a180ca7a6d6` | 2026-08-11 | pipen_cli_gbatch/daemons.py | fix: update workdir handling and refactor mounted_to_cloud for async support | tests/property/test_daemon_properties.py::test_mounted_to_cloud_resolves_paths_async |
| `fbb537c4faa7df157e33257c1f9302d0c1e0c3d6` | 2026-08-10 | pipen_cli_gbatch/__init__.py | fix: update jobname prefix regex in test for CliGbatchDaemonPlain | tests/property/test_daemon_properties.py::test_jobname_prefix_bounded_length_deterministic |
| `a722ca1db5c2944b51050ded95182e40cd56a91e` | 2026-08-10 | pipen_cli_gbatch/__init__.py | fix: conditionally set _other_opts in CliGbatchPlugin based on plain attribute | tests/property/test_plugin_properties.py::test_parse_args_plain_other_opts |
| `b5df7f7df74d2cf12409bbdc898e9568f202a53a` | 2026-08-10 | pipen_cli_gbatch/__init__.py | fix: decode log residues before printing in CliGbatchDaemon and XquteCliGbatchPlugin | tests/property/test_daemon_properties.py::test_log_residues_decoded_before_printing |
| `b6f0626f0e418c7a32c146db22e639062492110c` | 2026-08-08 | pipen_cli_gbatch/__init__.py | fix: update log file path to include command name | tests/property/test_daemon_properties.py::test_pipeline_log_path_includes_command_name |
| `4ac9a17de7bfe524c59c0a806778a6fc779f5ad1` | 2026-08-08 | pipen_cli_gbatch/__init__.py | fix: sanitize job name prefix by replacing invalid characters | tests/property/test_daemon_properties.py::test_jobname_prefix_sanitized_valid |
| `9bb49cbec2d4e036638b13d376e32f687d80d175` | 2026-06-11 | pipen_cli_gbatch/__init__.py | fix: retrieve job ID if not provided when submitting job in detached mode | tests/property/test_daemon_properties.py::test_run_nowait_refetches_missing_jid |
| `81522c8f0f8c92eb16561dd6741fa3ca2531c834` | 2026-06-11 | pipen_cli_gbatch/__init__.py | fix: fix --help not printing the options | tests/property/test_plugin_properties.py::test_cli_help_lists_options |
| `42136793ac5cb4edc2d976297438ae4f831fab3c` | 2026-06-11 | pipen_cli_gbatch/__init__.py | fix: update usage message for pipen gbatch command | tests/property/test_plugin_properties.py::test_cli_usage_mentions_command_placeholder |
| `c7479ac44f3af3ad8b9dc6253e546cb59f668103` | 2026-06-11 | pipen_cli_gbatch/__init__.py | fix: update help message display for pipen gbatch with no arguments | tests/property/test_plugin_properties.py::test_cli_no_args_prints_help_and_exits_zero |
| `6bdebbe81d461c247c9226c9fdf8b4f921ec582d` | 2026-06-11 | pipen_cli_gbatch/__init__.py | fix: add help message and exit for pipen gbatch with no arguments | tests/property/test_plugin_properties.py::test_cli_no_args_prints_help_and_exits_zero |
| `a160cebb129a56d6c4ade53d1bfea4440d1c3903` | 2026-05-19 | pipen_cli_gbatch/__init__.py | fix: update log messages to clarify stdout and stderr usage in CliGbatchDaemon | tests/property/test_daemon_properties.py::test_run_nowait_prints_view_logs_guidance |
| `cc68ecc961ae66f1e650945bd627e187b3112a05` | 2026-04-22 | pipen_cli_gbatch/__init__.py | fix: pass environment variables to xqute.feed in CliGbatchDaemon | tests/property/test_daemon_properties.py::test_run_wait_passes_envs_to_feed |
| `ee09ab1184b51cf08b9208d04d17edd88ab54007` | 2026-02-24 | pipen_cli_gbatch/__init__.py | fix: update config loading method to use async loading | tests/property/test_daemon_properties.py::test_async_config_arg_resolution |
| `db3fbf445add7f19ce8d4ed505778f4a1daae67f` | 2026-02-17 | pipen_cli_gbatch/__init__.py | fix: handle case when job is already running | tests/property/test_daemon_properties.py::test_run_wait_handles_already_running |
| `6c9a7a9a212394cbd64d1703a8777eaf75d5ade5` | 2026-01-14 | pipen_cli_gbatch/__init__.py | fix: enhance job name handling to make sure it is within length of 48 (required by google batch) | tests/property/test_daemon_properties.py::test_jobname_prefix_bounded_length_deterministic |
| `96729c03db73b11bbd0cb5bec24a75c2de006271` | 2025-11-21 | pipen_cli_gbatch/__init__.py | fix: allow to inherit from default profile for other running profiles in config files | tests/property/test_plugin_properties.py::test_profile_inherits_default_and_overrides |
| `e32dabff2db0f11532c3faa579179ad01cefd9e6` | 2025-11-11 | - | Fix missing backports-asyncio-runner dependency for Python 3.10 (0.1.4) (#1) | packaging/dependency metadata only - pyproject.toml and poetry.lock |
| `5e36e458ac712a788dbe24ad183dc168f507dfb9` | 2025-10-21 | pipen_cli_gbatch/__init__.py | fix: remove existing stdout log file (run-latest.log) before creating a new one | tests/property/test_daemon_properties.py::test_pipeline_run_wait_unlinks_stale_log |
| `53ca5602e6e472dc39e28ee0f5c1639ff42320dc` | 2025-10-16 | pipen_cli_gbatch/__init__.py | fix: ensure mount is a list before appending source and target | tests/property/test_daemon_properties.py::test_add_mount_normalizes_mount_to_list |
| `7330ebead19ca572b8acb6232829e313f645ce88` | 2025-10-16 | pipen_cli_gbatch/__init__.py | fix: improve waiting for running logs | tests/property/test_daemon_properties.py::test_plugin_waits_for_running_log_file |
| `52114fe131c05ec9ee45124a0874c6b11faf6191` | 2025-10-03 | pipen_cli_gbatch/__init__.py | fix: fix workdir with mount_as_cwd for plain commands | tests/property/test_daemon_properties.py::test_plain_workdir_with_mount_as_cwd |
| `89e0ac06217a8afdc9e83258a6ac62604b8907b6` | 2025-10-01 | pipen_cli_gbatch/__init__.py | tests: fix tests (0.0.6) | tests/property/test_daemon_properties.py::test_pipeline_workdir_falls_back_to_command_arg |
| `6bccd469f374cce8c72386037e00cae570760172` | 2025-09-30 | pipen_cli_gbatch/__init__.py | fix: add checks for stdout and stderr populators before accessing residues | tests/property/test_daemon_properties.py::test_plugin_guards_none_poplulators |
| `76d9dbe77d723d264c91ec7fb14c3f2a4832f941` | 2025-09-26 | pipen_cli_gbatch/__init__.py | fix: append mount when it is already set in profile | tests/property/test_plugin_properties.py::test_profile_mount_merge |
| `91c3480cd86b817425b0ee0242e5c6b8018fcf1e` | 2025-09-26 | pipen_cli_gbatch/__init__.py | fix: improve validation for parsed command options to make sure options like list to get updated | tests/property/test_plugin_properties.py::test_profile_defaults_fill_list_options |
| `150556fa13f50d24cb5bdd33efd807c3e244d62a` | 2025-09-26 | pipen_cli_gbatch/__init__.py | fix: ensure config name is set correctly for plain commands | tests/property/test_daemon_properties.py::test_plain_daemon_name_nonempty_stable |
| `f46fa3cb1d7eb54467deb77543e30d2da1cab11a` | 2025-09-02 | pipen_cli_gbatch/__init__.py | fix: add job initialization handling in XquteCliGbatchPlugin | tests/property/test_daemon_properties.py::test_plugin_sets_log_paths_on_job_start |
| `2d7c2c90c748e2b86558ef39879c561cefc3f368` | 2025-09-02 | pipen_cli_gbatch/__init__.py | fix: enhance label handling in CliGbatchDaemon | tests/property/test_daemon_properties.py::test_labels_list_converted_to_dict |
| `8cceee76362d0ed5c8ee388d8c96f9c7e2f39483` | 2025-09-02 | - | fix: update pyproject.toml structure | packaging metadata only - pyproject.toml restructure |
| `82c44c43334be7a9bee307e40c4ad066bc62ca6c` | 2025-09-02 | pipen_cli_gbatch/__init__.py | fix: improve workdir handling in CliGbatchDaemon | tests/property/test_daemon_properties.py::test_pipeline_workdir_falls_back_to_command_arg |
| `5266c3ba3abd683d49edc1b78c29b38b3c5ef0f1` | 2025-09-02 | - | fix(tests): update symlink handling in MockXquteGbatchScheduler | tests only - mock scheduler symlink handling in tests/mock/mocks.py |
| `c10d89316f60c5daebf5bb7415560f1856abfc98` | 2025-09-02 | - | fix: add version flag to mutually exclusive actions | CLI args template only - mutually exclusive --version group in daemon_args.toml |

## Pre-fix verification (parent run)

Each test's `pre_fix_commit` was checked out in a temporary git worktree, `tests/property/` was copied there, and the test was run with the repository venv (`PYTHONPATH=<worktree>`). "failed" = an assertion failed on pre-fix code; "errored" = collection/import error because a symbol or API used by the test did not exist yet at the pre-fix commit. Raw results: `tests/property/verification.json`.

| test nodeid | pre-fix commit | result at pre-fix | observed |
|---|---|---|---|
| `tests/property/test_plugin_properties.py::test_profile_inherits_default_and_overrides` | `e32dabff2db0f11532c3faa579179ad01cefd9e6` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_plugin_properties.py::test_profile_defaults_fill_list_options` | `150556fa13f50d24cb5bdd33efd807c3e244d62a` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_plugin_properties.py::test_profile_mount_merge` | `91c3480cd86b817425b0ee0242e5c6b8018fcf1e` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_plugin_properties.py::test_parse_args_plain_other_opts` | `62c43482235d2ba5bb0557d9eee5da150a60152a` | failed (assertion) at pre-fix | E   AssertionError: assert not True |
| `tests/property/test_plugin_properties.py::test_cli_help_lists_options` | `270cbe2520ce134acd3c8d72b5b26721ede7b889` | failed (assertion) at pre-fix | assert flag in help_text |
| `tests/property/test_plugin_properties.py::test_cli_usage_mentions_command_placeholder` | `2eca0683f066dcb2c5fb86f506951b3453ac7090` | failed (assertion) at pre-fix | assert "pipen gbatch" in usage |
| `tests/property/test_plugin_properties.py::test_cli_no_args_prints_help_and_exits_zero` | `01477cfe0c2ab883a3280b8e501bf75e1ab8d510` | failed (assertion) at pre-fix | E   AttributeError: 'Namespace' object has no attribute 'command' |
| `tests/property/test_daemon_properties.py::test_pipeline_workdir_falls_back_to_command_arg` | `5d29a276ccbdb6a7003fadcbb5dc3d991df1ada2` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_plain_workdir_with_mount_as_cwd` | `275b8a6e7f4c8b9b1b1b0cf040a7c85a314325ed` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_mounted_to_cloud_resolves_paths_async` | `638b67ea047024d1f00649cf1e9e9bec7ba0082a` | failed (assertion) at pre-fix | E       bucket='a0',  # or any other generated value |
| `tests/property/test_daemon_properties.py::test_plain_daemon_name_nonempty_stable` | `cdfa66d287f69b29588f8890bbf6df844ff7563a` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_pipeline_log_path_includes_command_name` | `57fdc916da583c4b447ce62215454ee95685768e` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-57fdc916da/pip |
| `tests/property/test_daemon_properties.py::test_jobname_prefix_sanitized_valid` | `f521b3c9ecec12673992f3174165810ab30bf766` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-f521b3c9ec/pip |
| `tests/property/test_daemon_properties.py::test_jobname_prefix_bounded_length_deterministic` | `f204eebc772d16d7b4bb86e2bf19c9c5f2001e4c` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-f204eebc77/pip |
| `tests/property/test_daemon_properties.py::test_add_mount_normalizes_mount_to_list` | `302874e9a79eb94a1d9d8956f2cfdd895d7beba2` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_labels_list_converted_to_dict` | `8cceee76362d0ed5c8ee388d8c96f9c7e2f39483` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_async_config_arg_resolution` | `85dc7ba6014f89e43eba199444cb1564ab4a40db` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-85dc7ba601/pip |
| `tests/property/test_daemon_properties.py::test_run_wait_passes_envs_to_feed` | `1a30c3846cd5b5df59aaff65f11c366c8391b5ca` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-1a30c3846c/pip |
| `tests/property/test_daemon_properties.py::test_run_wait_handles_already_running` | `b3de5695bf94431f2455bad8e0cae90c7cc7bc05` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-b3de5695bf/pip |
| `tests/property/test_daemon_properties.py::test_run_nowait_refetches_missing_jid` | `81522c8f0f8c92eb16561dd6741fa3ca2531c834` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-81522c8f0f/pip |
| `tests/property/test_daemon_properties.py::test_run_nowait_prints_view_logs_guidance` | `a9744a148808e5acadaa34043b9981d94ef00478` | errored at pre-fix | E   ImportError: cannot import name 'CliGbatchDaemonPlain' from 'pipen_cli_gbatch' (/home/pwwang/github/.opt-run/property/prefix/pipen-cli-gbatch-a9744a1488/pip |
| `tests/property/test_daemon_properties.py::test_pipeline_run_wait_unlinks_stale_log` | `c3870427768dc3fbc1f3982f2c0b6a4c928edca4` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_plugin_waits_for_running_log_file` | `1f24c0a04aa9c7d9d97a67bb761b2eacf23dd673` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_plugin_guards_none_poplulators` | `28a8ca731a241ad5d74c080df9e8ba2d75a7796a` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_log_residues_decoded_before_printing` | `1ded31d931f7947378d1f93e3f952c0407425e26` | errored at pre-fix | E   ModuleNotFoundError: No module named 'pipen_cli_gbatch.mixin' |
| `tests/property/test_daemon_properties.py::test_plugin_sets_log_paths_on_job_start` | `2d7c2c90c748e2b86558ef39879c561cefc3f368` | errored at pre-fix | E   ModuleNotFoundError: No module named 'yunpath' |
| `tests/property/test_daemon_properties.py::test_view_logs_bypasses_command_name_and_outdir_setup` | `972d56bed7193abdc93526f6cc2c088339ff93e3` | failed (assertion) at pre-fix | E   Falsifying example: test_view_logs_bypasses_command_name_and_outdir_setup( |

Summary: 27 mapped tests; errored: 21, failed (assertion): 6.
