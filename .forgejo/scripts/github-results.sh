#!/usr/bin/env bash
# Looks up the test runs on GitHub that we still wait for, and sets their result
# as a commit status here. See ../README.md.
#
# Environment:
#   API      this repository in our server's API
#   TOKEN    may read the repository and set a commit status
#   CONTEXT  the name of the status
#   RUNS     the workflow's runs in GitHub's API. The fork is public: no login
set -euo pipefail

runs=${RUNS:-https://api.github.com/repos/kevinklaes/gascity/actions/workflows/fork-tests.yml/runs}
# A run ends after two hours at most. After this long, no result will come.
give_up=${GIVE_UP_SECONDS:-14400}

ours() {
  curl -fsS --retry 3 -K <(printf 'header = "Authorization: token %s"\n' "$TOKEN") "$@"
}

heads=$(ours "$API/pulls?state=open&limit=50" | jq -r '.[].head.sha')
main=$(ours "$API/branches/main" | jq -r '.commit.id')
for sha in $(printf '%s\n' "$heads" "$main" | sort -u); do
  # The age is reckoned here in jq: the time has our server's offset, or a Z.
  age=$(ours "$API/commits/$sha/statuses?limit=50" | jq -r --arg c "$CONTEXT" '
    def seconds: .[0:19] + "Z" | fromdate;
    def offset: if test("[+-][0-9]{2}:[0-9]{2}$")
      then (.[-6:-5] + "1" | tonumber) * ((.[-5:-3] | tonumber) * 3600 + (.[-2:] | tonumber) * 60)
      else 0 end;
    [.[] | select(.context == $c)] | max_by(.id)
    | select(. != null and .status == "pending")
    | .created_at | now - (seconds - offset) | floor')
  [ -n "$age" ] || continue

  # GitHub allows 60 of these an hour without a login. If it refuses, the next
  # turn asks again.
  if ! run=$(curl -fsS "$runs?head_sha=$sha&per_page=1" | jq -c '.workflow_runs[0] // {}'); then
    echo "::warning::GitHub gave no answer for ${sha:0:9}"
    continue
  fi
  result=$(jq -r 'if .status == "completed" then .conclusion else "" end' <<<"$run")
  case "$result" in
    success) state=success text=passed ;;
    "")
      if [ "$age" -lt "$give_up" ]; then
        echo "${sha:0:9}: no result yet, $((age / 60)) min"
        continue
      fi
      state=error text="no result from GitHub"
      ;;
    *) state=failure text=$result ;;
  esac
  url=$(jq -r '.html_url // "https://github.com/kevinklaes/gascity/actions"' <<<"$run")
  jq -n --arg s "$state" --arg c "$CONTEXT" --arg d "$text" --arg u "$url" \
    '{state: $s, context: $c, description: $d, target_url: $u}' |
    ours -H 'Content-Type: application/json' --data-binary @- -o /dev/null "$API/statuses/$sha"
  echo "${sha:0:9}: $state ($text)"
done
