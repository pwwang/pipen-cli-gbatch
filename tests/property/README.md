# Property tests for pipen-cli-gbatch

These tests encode general invariants restored by historical bug fixes in
`pipen-cli-gbatch`: CLI/profile parsing, workdir and mount resolution, jobname
sanitization and length bounds, labels, log paths/decoding, and scheduler/plugin behavior.

Run from the worktree root:

```bash
/home/pwwang/github/pipen-cli-gbatch/.venv/bin/python -m pytest tests/property -p no:cacheprovider -o addopts="" -q
```

Hypothesis settings: `max_examples=50`, `deadline=None`, `database=None`;
tests are offline/deterministic and temp files stay under pytest's tmp dir.
