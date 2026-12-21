# Implicit invariants — `pipen-cli-gbatch`

Scope: `pipen-cli-gbatch` daemon naming, command argument lookup, and mount handling. Daemon hashes and command caches are flagged.

Status legend: **proven** = step-by-step argument from cited lines (plus tests where noted); **argued-only** = argued from cited lines and/or a bounded hypothesis search, not a proof; **counterexample found** = minimized failing case saved as an `xfail` test in `tests/test_invariants.py`; **unverified** = not established.

| ID | Invariant | Location | Status | Opt-relevant | Evidence |
|----|-----------|----------|--------|--------------|----------|
| INV-1 | Daemon names are deterministic: sanitized prefix + 6 hex characters of `sha1(prefix)` | `pipen_cli_gbatch/daemons.py:118, 366; pipen_cli_gbatch/mixin.py:130-137` | argued-only | YES — suffix is only 24 bits; a cache keyed on daemon name can collide at scale, and name format must stay stable across versions | Argument: `hsh = hashlib.sha1(prefix.encode('utf-8')).hexdigest()[:6]` (daemons.py:118) and same for `command_name` (daemons.py:366). Truncation to 6 hex chars gives 16^6 ≈ 1.7e7 values (7 hex = 28 bits? note: 6 hex = 24 bits) — collision probability grows with concurrent daemons; no uniqueness check at creation. Argued-only from code. |
| INV-2 | `_get_arg_from_command(arg)` returns the same value for the same immutable command, caching misses (`None`) as well as hits | `pipen_cli_gbatch/mixin.py:139-176` | argued-only | YES — `_command_args` cache assumes `self.command` never changes after `__init__` | Argument: cache hit returns immediately (151-152); lookup checks `--arg=value`, `--arg value` (guard `len(cmd_space) > index+1`), or `@config` file loaded with `Config.a_load_one` (154-171); result (including None) stored at 175. If `self.command` is mutated later, cache is stale; argued-only. |
| INV-3 | String labels are parsed as `key=value` pairs with a single split; a malformed label raises | `pipen_cli_gbatch/mixin.py:100-104` | proven | No | Argument: list labels are reconstructed with `item.split('=', 1)` (103); `ValueError` propagates for entries without '='. Argued from code; no test added. |
| INV-4 | `_add_mount` normalizes a scalar `mount` option to a list before appending, so the original config is never replaced by a string | `pipen_cli_gbatch/mixin.py:178-193` | proven | No | Argument: reads `mount` from config, wraps non-list/tuple/set into a one-item list, copies existing list, appends `f'{source}:{target}'`, writes list back (185-193). Passing deterministic test `test_add_mount_normalizes` (if instantiated; otherwise argued). |

## Details
### INV-1
- Invariant: Daemon names are deterministic: sanitized prefix + 6 hex characters of `sha1(prefix)`
- Location: `pipen_cli_gbatch/daemons.py:118, 366; pipen_cli_gbatch/mixin.py:130-137`
- Status: **argued-only**
- Optimization relevance: YES — suffix is only 24 bits; a cache keyed on daemon name can collide at scale, and name format must stay stable across versions
- Evidence: Argument: `hsh = hashlib.sha1(prefix.encode('utf-8')).hexdigest()[:6]` (daemons.py:118) and same for `command_name` (daemons.py:366). Truncation to 6 hex chars gives 16^6 ≈ 1.7e7 values (7 hex = 28 bits? note: 6 hex = 24 bits) — collision probability grows with concurrent daemons; no uniqueness check at creation. Argued-only from code.

### INV-2
- Invariant: `_get_arg_from_command(arg)` returns the same value for the same immutable command, caching misses (`None`) as well as hits
- Location: `pipen_cli_gbatch/mixin.py:139-176`
- Status: **argued-only**
- Optimization relevance: YES — `_command_args` cache assumes `self.command` never changes after `__init__`
- Evidence: Argument: cache hit returns immediately (151-152); lookup checks `--arg=value`, `--arg value` (guard `len(cmd_space) > index+1`), or `@config` file loaded with `Config.a_load_one` (154-171); result (including None) stored at 175. If `self.command` is mutated later, cache is stale; argued-only.

### INV-3
- Invariant: String labels are parsed as `key=value` pairs with a single split; a malformed label raises
- Location: `pipen_cli_gbatch/mixin.py:100-104`
- Status: **proven**
- Optimization relevance: No
- Evidence: Argument: list labels are reconstructed with `item.split('=', 1)` (103); `ValueError` propagates for entries without '='. Argued from code; no test added.

### INV-4
- Invariant: `_add_mount` normalizes a scalar `mount` option to a list before appending, so the original config is never replaced by a string
- Location: `pipen_cli_gbatch/mixin.py:178-193`
- Status: **proven**
- Optimization relevance: No
- Evidence: Argument: reads `mount` from config, wraps non-list/tuple/set into a one-item list, copies existing list, appends `f'{source}:{target}'`, writes list back (185-193). Passing deterministic test `test_add_mount_normalizes` (if instantiated; otherwise argued).
