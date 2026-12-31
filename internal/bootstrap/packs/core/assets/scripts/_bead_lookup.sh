#!/usr/bin/env bash
# _bead_lookup.sh — look a bead up without mistaking a refusal for absence.
#
# Sourced by core maintenance scripts, after _bd_trace.sh. A store that is
# busy, asleep or unreachable makes `gc bd show` exit 1, exactly as an id that
# does not exist does. bead_lookup tells the two apart, so that no script
# releases, resets, deletes or forgets something because a lookup failed.
#
#   bead_lookup <id>
#     0  found: prints the JSON of `gc bd show --json -- <id>`
#     1  gone: the store says the id does not exist
#     2  unknown: everything else, including a success without a bead
#
# "Gone" needs exit code 1 and one whole stderr line that reads exactly
#
#   Issue <id> not found
#
# as bd 1.5.1 prints it, before a "Hint:" line. gc adds stderr lines of its own, and other failures
# also say "not found" (a rig, an executable), so nothing looser is safe. If a
# later bd words the line differently, every missing bead reads as unknown:
# callers then keep what they could have dropped. Check it on a bd upgrade.
#
# Caller contract: GC_CITY_PATH or GC_CITY names the city. gc sends the lookup
# to the store that owns the id's prefix, a rig's or the city's, and passes on
# that store's answer alone. The lookup runs in the city's folder with an empty
# GC_RIG, which keeps the caller's surroundings out: an id whose prefix no rig
# owns is then asked of the city's store, not of the store of a rig the caller
# happens to stand in. Without a city the answer is unknown.

# __bead_show prints what `gc bd show` prints and returns 0, 1 or 2 as above,
# without checking that a success carries a bead.
__bead_show() {
    local id="$1"
    local city="${GC_CITY_PATH:-${GC_CITY:-}}"
    local errors=""
    local line
    local rc=0

    [ -n "$id" ] && [ -n "$city" ] || return 2
    # stdout passes through on descriptor 3; stderr is held to be read.
    { errors=$(
        exec 2>&1 >&3 3>&-
        cd "$city" >/dev/null || exit 2
        export GC_RIG=""
        gc bd show --json -- "$id"
    ) || rc=$?; } 3>&1
    [ "$rc" -ne 0 ] || return 0
    [ "$rc" -eq 1 ] || return 2
    # bd fell back to an empty local database, which has no bead at all.
    if grep -qi 'auto-importing' <<<"$errors" \
        && grep -qi 'into empty database' <<<"$errors"; then
        return 2
    fi
    while IFS= read -r line; do
        [ "$line" != "Issue $id not found" ] || return 1
    done <<<"$errors"
    return 2
}

bead_lookup() {
    local json

    json=$(__bead_show "$1") || return $?
    printf '%s\n' "$json" | jq -e '
        (if type == "array" then .[0] else . end)
        | type == "object" and ((.id // "") != "")
    ' >/dev/null 2>&1 || return 2
    printf '%s\n' "$json"
}
