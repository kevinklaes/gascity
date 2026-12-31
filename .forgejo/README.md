# CI on our Forgejo runners

This directory belongs to our fork, `kevinklaes/gascity`. Upstream doesn't have
it, so upstream merges don't touch it.

`main` is our build: an upstream release plus our fixes. Upstream's own main is
the branch `upstream-main`; nothing runs there.

## What runs

`workflows/ci.yml` runs on every pull request to `main` and on every push
to it. There is no path filter, so every pull request gets a result.

| Job | What it does | Runner |
| --- | --- | --- |
| Build, vet and fast tests | `make build`, `make vet`, `make test-fast-parallel` | `CI_RUNS_ON_E2E`, else `["big"]` |
| zizmor | Audits the workflow files in this directory | `CI_RUNS_ON`, else `["small"]` |

The runner names are Actions variables. The Go job must never run on `small`:
one `cmd/gc` test build needs more memory than that runner has. `big` has one
slot for every city, so the Go work is one job, and a new push to a pull request
cancels its older run.

Forgejo uses only one workflow directory per commit, and `.forgejo/workflows`
comes first. A commit that has it runs nothing from `.github/workflows`. Leave
upstream's files there anyway: Go tests read them, and deleting them would make
upstream merges conflict.

## The tests on GitHub

From 1.6.1 on, the Go tests run on our public fork on GitHub, because our
runners don't have enough memory to compile them. `workflows/github-results.yml`
runs here every 5 minutes. For `main` and each open pull request with a pending
status "GitHub / Build, vet and fast tests" it looks up the run there and sets
the status to green or red. It is on `main` already, because Forgejo runs a
schedule only from the default branch. The 1.6.1 branch explains the rest.

## Heavy tests, at night

`workflows/heavy.yml` runs the suites that are too long for a pull request:
acceptance Tier A, the bead storage and review formula integration tests, and
the `cmd/gc` tests that start real processes. The jobs run one after the other
on `big`.

It starts every night at 09:17 UTC on the default branch, and does nothing if
that commit already has a result. The result is the commit status `heavy-tests`,
green or red. To test a commit again, start the workflow by hand on the Actions
page: that always runs.

`main` must stay the repo's default branch: Forgejo runs a schedule only from
there.

## Moving it with a gc upgrade

1. Merge the upstream release tag into `main` through a pull request. Keep
   `.forgejo/` as it is.
2. Go comes from `go.mod`, and dolt and bd come from `deps.env`. They move with
   the upgrade.
3. Check these by hand, because nothing updates them for us: the commit SHAs of
   `actions/checkout` and `actions/setup-go`, and `ZIZMOR_VERSION`.

## The pre-push hook stays bypassed

Upstream's `.githooks/pre-push` runs `make test-fast-parallel` before a push. We
keep the file as upstream has it, but this rig's `core.hooksPath` skips it, so
the suite doesn't run on the laptop. CI runs the same target instead. Locally,
run only the tests of the packages you changed.

## No Renovate

Upstream owns this repo's dependencies, and we get its updates with each gc
upgrade. Don't add the `renovate-shared` topic to this repo. `renovate.json` is
upstream's and stays as it is.

## Reading a red run

Open the step "Show what failed". It prints the end of each failed test log,
then every failed test with the lines that say why. The test runner's own output
shows only the first 240 lines of a failed log, which often leaves the failure
out. If that step is empty, the failure is in the output of the step that
failed.

A run that hangs stops at the 90-minute limit of "Fast tests". Every 5 minutes
that step prints the memory in use and the largest processes, and "Show what
failed" prints the end of the log that was being written.

The step "Memory used" shows whether the job ran out of memory: look for
`oom_kill` above 0 in `memory.events`.

Compiling the `cmd/gc` test package is the peak. Without a limit it takes over
6 GiB (measured on macOS), more than the job has, so "Fast tests" gives the Go
build tools a memory limit through `GOFLAGS`. If that package outgrows the
limit, the runner needs more memory.

Agents can read the log with `bin/forgejo-ci-log` from the aurora repo.

## Tests that don't run here

Most tests skip themselves when a tool is missing, so a green run doesn't mean
that every test ran. The step "Check the tools the tests look for" fails the job
when one of the tools we install is gone.

CI doesn't show skips: `make test-fast-parallel` prints a job's log only when the
job fails. This list comes from reading the tests, and a green run can't confirm
it. These are the known skips:

| Not run | Why |
| --- | --- |
| The `genclient` drift test | `oapi-codegen` isn't installed. The check belongs to `make spec-ci` |
| Live `herdr` and `claude` tests | Upstream made them opt-in |
| `TestPokeActivityRealTmux` | Opt-in: needs `GC_TMUX_INTEGRATION=1` |
| `TestMCPMailConformanceLive` | Opt-in: needs `GC_TEST_MCP_MAIL` |
| `TestPackRegistryLiveGascityPacksCatalog` | Opt-in: needs `GC_TEST_GASCITY_PACKS_REGISTRY` |
| The Postgres case of `TestMetadataEmptyStringClearContract` | Always skips: upstream hasn't written it yet |
| `TestConn_ExecOverRealLocalhost` | Needs passwordless ssh to localhost |
| Process-backed `cmd/gc` tests | The fast set turns them off with `GC_FAST_UNIT=1`. They belong to `make test-cmd-gc-process-parallel`, which runs at night |
| `loadavg.default_path_opens_proc_loadavg` in `scripts/test-local-concurrency.sh`, and `TestSpoolSweepCapsSuccessfulPhysicalDirectoryOpenatCalls` | They need `strace`, which we don't install: with it, the first one failed in the job container because the trace didn't show the file |
| The six `internal/workspacesvc` tests that start a real orphan (`spawnOrphanForTest`) | They need orphans to go to PID 1. Here `tini` adopts them, because PID 1 in the job container is `sleep`, which never reaps |
| Tests that need macOS or root | The runner is Linux and doesn't run as root |

Not confirmed: `TestDelegatedExecPathsRefuseHostSystemctl` skips if the job image
has no `systemctl`. Tests with the `integration` build tag aren't in this list,
because the fast set doesn't compile them.

We exclude no test ourselves. If one has to be excluded later, exclude it by
name and add it here with the reason and its bead.
