# Owned by the fork kevinklaes/gascity: the parts of `make test-fast-parallel`,
# one at a time, so that .github/workflows/fork-tests.yml can give each a machine
# of its own. The commands are those of scripts/test-local-parallel, and TEST_ENV
# is the clean environment from the Makefile. Use it together with that one:
#
#   make -f Makefile -f .github/fork-tests.mk fork-core
#   make -f Makefile -f .github/fork-tests.mk fork-cmd-gc PART=1

.PHONY: fork-core fork-cmd-gc

# Everything except cmd/gc.
fork-core:
	$(TEST_ENV) GC_FAST_UNIT=1 go test -count=1 -timeout 20m $$(go list ./... | grep -v '^github.com/gastownhall/gascity/cmd/gc$$')

# One sixth of cmd/gc.
fork-cmd-gc:
	$(TEST_ENV) GC_FAST_UNIT=1 GO_TEST_COUNT=1 GO_TEST_TIMEOUT=20m ./scripts/test-go-test-shard ./cmd/gc $(PART) 6
