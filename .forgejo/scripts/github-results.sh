#!/usr/bin/env bash
# Looks up the test runs on GitHub that we still wait for, and sets their result
# as a commit status here. See ../README.md.
#
# Environment:
#   API      this repository in our server's API
#   TOKEN    may read the repository and set a commit status
#   CHECKS   one line for each workflow on GitHub: <file>=<name of the status>
#   GITHUB   the fork in GitHub's API. It is public: no login
set -euo pipefail

github=${GITHUB:-https://api.github.com/repos/kevinklaes/gascity}
# A run ends after two hours at most. After this long, no result will come.
give_up=${GIVE_UP_SECONDS:-14400}

ours() {
  curl -fsS --retry 3 -K <(printf 'header = "Authorization: token %s"\n' "$TOKEN") "$@"
}

look_up() {
  local sha=$1 workflow=$2 context=$3 age run result state text url
  # The age is reckoned here in jq: the time has our server's offset, or a Z.
  age=$(ours "$API/commits/$sha/statuses?limit=50" | jq -r --arg c "$context" '
    def seconds: .[0:19] + "Z" | fromdate;
    def offset: if test("[+-][0-9]{2}:[0-9]{2}$")
      then (.[-6:-5] + "1" | tonumber) * ((.[-5:-3] | tonumber) * 3600 + (.[-2:] | tonumber) * 60)
      else 0 end;
    [.[] | select(.context == $c)] | max_by(.id)
    | select(. != null and .status == "pending")
    | .created_at | now - (seconds - offset) | floor')
  [ -n "$age" ] || return 0
  # The run of a commit that was just sent again may not be there yet, and the
  # answer would be the older run.
  [ "$age" -ge 60 ] || return 0

  # GitHub allows 60 of these an hour without a login. If it refuses, the next
  # turn asks again.
  if ! run=$(curl -fsS "$github/actions/workflows/$workflow/runs?head_sha=$sha&per_page=1" | jq -c '.workflow_runs[0] // {}'); then
    echo "::warning::GitHub gave no answer for ${sha:0:9}, $workflow"
    return 0
  fi
  result=$(jq -r 'if .status == "completed" then .conclusion else "" end' <<<"$run")
  case "$result" in
    success) state=success text=passed ;;
    "")
      if [ "$age" -lt "$give_up" ]; then
        echo "${sha:0:9} $context: no result yet, $((age / 60)) min"
        return 0
      fi
      state=error text="no result from GitHub"
      ;;
    *) state=failure text=$result ;;
  esac
  url=$(jq -r '.html_url // "https://github.com/kevinklaes/gascity/actions"' <<<"$run")
  jq -n --arg s "$state" --arg c "$context" --arg d "$text" --arg u "$url" \
    '{state: $s, context: $c, description: $d, target_url: $u}' |
    ours -H 'Content-Type: application/json' --data-binary @- -o /dev/null "$API/statuses/$sha"
  echo "${sha:0:9} $context: $state ($text)"
}

heads=$(ours "$API/pulls?state=open&limit=50" | jq -r '.[].head.sha')
main=$(ours "$API/branches/main" | jq -r '.commit.id')
for sha in $(printf '%s\n' "$heads" "$main" | sort -u); do
  while IFS='=' read -r workflow context; do
    [ -z "$workflow" ] || look_up "$sha" "$workflow" "$context" </dev/null
  done <<<"$CHECKS"
done
