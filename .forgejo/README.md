# CI on our Forgejo runners

This directory belongs to our fork, `kevinklaes/gascity`. Upstream doesn't have
it, so a normal upstream merge doesn't touch it. A gc upgrade starts from
upstream's tree, so there it has to be put back: see "Moving it with a gc
upgrade".

`main` is our build: an upstream release plus our fixes. Upstream's own main is
the branch `upstream-main`; nothing runs there.

## What runs

`workflows/ci.yml` runs on every pull request to `main` or to a branch
`upgrade/**`, where the next upstream release is prepared, and on every push to
`main`. There is no path filter, so every pull request gets a result.

| Job | What it does | Runner |
| --- | --- | --- |
| Send to GitHub for the tests | Looks for private names, pushes the commit to GitHub, sets the result to pending | `CI_RUNS_ON`, else `["small"]` |
| zizmor | Audits the workflow files in this directory | `CI_RUNS_ON`, else `["small"]` |

The runner names are Actions variables.

Forgejo uses only one workflow directory per commit, and `.forgejo/workflows`
comes first. A commit that has it runs nothing from `.github/workflows`. Leave
upstream's files there anyway: Go tests read them, and deleting them would make
upstream merges conflict.

## The tests on GitHub

Compiling the tests of `cmd/gc` takes about 9 GB since 1.6, and a job on our
largest runner has 5. GitHub gives a public repository machines with 16 GB for
free. So `make build`, `make vet-go` and `make test-fast-parallel` run there, in
`.github/workflows/fork-tests.yml`, on our public fork `kevinklaes/gascity`.

1. `scripts/send-to-github.sh` pushes the commit to `forgejo/pr-<number>` or
   `forgejo/main` there. The commit status "GitHub / Build, vet and fast tests"
   becomes pending here, so a pull request waits for it.
2. The push starts the tests on GitHub.
3. `workflows/github-results.yml` runs here every 5 minutes and looks up the
   result, for `main` and for open pull requests. It changes the status to green
   or red, with a link to the run. After 4 hours without a result the status
   becomes an error. A schedule runs only from the default branch, so a change to
   this workflow or its script works once it is on `main`.

**Everything that is pushed there is public, for good.** So the script first
searches the message, the file names and the added lines of each new commit for
the expression in the secret `PRIVATE_NAMES`, and pushes nothing if it finds
one. The log names the commit and the file, never the text. Removing the name in
a later commit doesn't help: take it out of the commit that added it.

Push only to branches below `forgejo/`, never to `main` and never a tag: those
start upstream's own workflows. They are also turned off in the fork's settings.
After an upgrade, check that they still are: a new release can bring new ones.

Secrets: `GH_PUSH_KEY`, a deploy key that can write to the fork only, and
`PRIVATE_NAMES`. GitHub holds nothing of ours.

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

1. Make a branch `upgrade/<version>` from `main`. Pull requests into it run the
   same CI as `main`.
2. Start with a merge commit that has exactly the release tag's tree and two
   parents: the branch, then the tag. Make it with `git commit-tree`.
   `git merge -s ours` is wrong here, because it keeps our tree.
3. Bring `.forgejo/` back, and then our patches, through pull requests into the
   branch. The last pull request goes from the branch to `main`.
4. Two pull requests need a merge commit: the one that holds the commit from
   step 2, and the last one, into `main`. Never squash or rebase them: git would
   no longer know the tag as an ancestor, and the next upgrade would conflict
   everywhere.
5. Go comes from `go.mod`, and dolt and bd come from `deps.env`. They move with
   the upgrade. Don't write their versions here.
6. Check what each `make` target that our workflows call does in the new release.
   The name can stay while the command changes: in 1.6, `make vet` and
   `make test-acceptance` moved to Bazel, which our runners don't have. We call
   `make vet-go` and `make test-acceptance-go` instead.
7. Check these by hand, because nothing updates them for us: the commit SHAs of
   `actions/checkout` and `actions/setup-go`, and `ZIZMOR_VERSION`.
8. Check the list "Tests that don't run here" against the new release.

## The pre-push hook stays bypassed

Upstream's `.githooks/pre-push` runs `make test-fast-parallel` before a push. We
keep the file as upstream has it, but this rig's `core.hooksPath` skips it, so
the suite doesn't run on the laptop. CI runs the same target instead. Locally,
run only the tests of the packages you changed.

The pre-commit hook does run. For staged Go files it first formats them with
`golangci-lint`, which must be on `PATH` at the version pinned in the `Makefile`.
Then it calls `make lint-changed`, which needs Bazel since 1.6. Without Bazel,
try the commit once. If Bazel is the only reason that it fails, run `gofmt -l` on
the changed files and `go vet` on their packages, then commit with `--no-verify`
and say so in the pull request.
The hook also regenerates the API and config files, so if the change touches
those, run the generators in `.githooks/pre-commit` by hand.

## No Renovate

Upstream owns this repo's dependencies, and we get its updates with each gc
upgrade. Don't add the `renovate-shared` topic to this repo. `renovate.json` is
upstream's and stays as it is.

## Reading a red run

For the Go tests, follow the link of the commit status to GitHub.

Open the step "Show what failed". It prints the end of each failed test log,
then every failed test with the lines that say why. The test runner's own output
is shorter: for each failed job at most 40 lines, either its `--- FAIL:` lines
with the two lines after each, or the end of the log if it has none. That names
the test but often leaves out the reason. If the step "Show what failed" is
empty, the failure is in the output of the step that failed.

A run that hangs stops at the time limit of "Fast tests". Every 5 minutes
that step prints the memory in use and the largest processes, and "Show what
failed" prints the end of the log that was being written.

The nightly jobs still run here. Their step "Memory used" shows whether one ran
out of memory: look for `oom_kill` above 0 in `memory.events`.

Agents read the log of a job here with `bin/forgejo-ci-log` from the aurora repo,
and the log on GitHub with `gh run view --log-failed`.

## Tests that don't run here

Most tests skip themselves when a tool is missing, so a green run doesn't mean
that every test ran. The step "Check the tools the tests look for" fails the job
when one of the tools we install is gone.

CI doesn't show skips: `make test-fast-parallel` prints a job's log only when the
job fails. This list comes from reading the tests, and a green run can't confirm
it. It isn't complete: it leaves out skips that depend on the machine or on the
shape of a test case.

| Not run | Why |
| --- | --- |
| Live `herdr` and `claude` tests | Upstream made them opt-in |
| `TestPokeActivityRealTmux` | Opt-in: needs `GC_TMUX_INTEGRATION=1` |
| `TestMCPMailConformanceLive` | Opt-in: needs `GC_TEST_MCP_MAIL` |
| `TestPackRegistryLiveGascityPacksCatalog` | Opt-in: needs `GC_TEST_GASCITY_PACKS_REGISTRY` |
| `TestV2G1Budget`, `TestV2GatherProductionShape` | Opt-in: need `GC_V2_G1=1` and `GC_V2_G1B_STORE` |
| `TestReplay` | Opt-in: needs `GC_V2_REPLAY_DIR` |
| `TestSimCoverageGate` | Opt-in: needs `GC_V2_SIM_COVERAGE_FILES` |
| `TestSplitStrictControllerSharesOneProjection` | Opt-in: needs `GC_TEST_SPLIT_STRICT=1` |
| `TestCommittedSpecAgainstBase` | Upstream's check for breaking API changes. Outside Bazel it has no base spec. `make openapi-breaking-check-go` runs the same check without Bazel; our CI doesn't call it |
| The Postgres case of `TestMetadataEmptyStringClearContract` | Always skips: upstream hasn't written it yet |
| `TestRalphFinalizeOuterExhaustsInnerPasses` | Always skips: nested ralph loops deadlock upstream |
| `TestGcBdUsesEnclosingRigWhenNoFlag`, `TestE1PreLeafBooleanHelpNoScopeEager` | Always skip: upstream's `ga-klo4gz` |
| The eight `cmd/gc` mount-namespace tests: those in `dolt_leak_guard_mntns_test.go` that call `startMntnsVictim`, and those in `tmux_leak_guard_mntns_test.go` that call `startTmuxServerInPrivateTmp` | They need `bwrap`, which we don't install. With it they would still skip if the job container can't make a mount namespace |
| Process-backed `cmd/gc` tests | The fast set turns them off with `GC_FAST_UNIT=1`. They belong to `make test-cmd-gc-process-parallel`, which runs at night |
| `loadavg.default_path_opens_proc_loadavg` in `scripts/test-local-concurrency.sh`, and `TestSpoolSweepCapsSuccessfulPhysicalDirectoryOpenatCalls` | They need `strace`, which we don't install: with it, the first one failed in the job container because the trace didn't show the file |
| The six `internal/workspacesvc` tests that start a real orphan (`spawnOrphanForTest`) | They need orphans to go to PID 1. Here `tini` adopts them, because PID 1 in the job container is `sleep`, which never reaps |
| Tests that need macOS or root | The runner is Linux and doesn't run as root |

Not confirmed: these skip if the job image doesn't have the tool. We don't
install any of them.

| Test | Tool |
| --- | --- |
| `TestDelegatedExecPathsRefuseHostSystemctl` | `systemctl` |
| `TestGateAgainstOasdiff` | `oasdiff` |
| `TestExecJourneyOnScreen`, `TestScreenReferenceIsConformant` | `screen` |
| The `zsh` case of `TestAttachedRigScopeShellToken` | `zsh` |

Tests with the `integration` build tag aren't in these lists, because the fast
set doesn't compile them.

We exclude no test ourselves. If one has to be excluded later, exclude it by
name and add it here with the reason and its bead.
