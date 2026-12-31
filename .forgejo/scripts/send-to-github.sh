#!/usr/bin/env bash
# Sends one commit to our public fork on GitHub, where fork-tests.yml runs the
# tests that need more memory than our runners have. See ../README.md.
#
#   send-to-github.sh <commit> <name>      pushes it to forgejo/<name> there
#
# Everything it pushes becomes public. So it first searches the commits that
# GitHub doesn't have yet for private names, and on a match it pushes nothing.
#
# Environment:
#   PRIVATE_NAMES  a regular expression for grep -E
#   GH_PUSH_KEY    a deploy key for the fork; without it, ssh's own setup is used
#   GITHUB_PUSH, GITHUB_FETCH, UPSTREAM_FETCH   other addresses, for a test
set -euo pipefail

commit=$(git rev-parse --verify "$1^{commit}")
name=$2
if ! [[ $name =~ ^[a-z0-9][a-z0-9.-]*$ ]]; then
  echo "::error::not a branch name for GitHub: $name"
  exit 1
fi
if [ -z "${PRIVATE_NAMES:-}" ]; then
  echo "::error::PRIVATE_NAMES isn't set, so nothing can be checked"
  exit 1
fi
push=${GITHUB_PUSH:-git@github.com:kevinklaes/gascity.git}
fetch=${GITHUB_FETCH:-https://github.com/kevinklaes/gascity.git}
upstream=${UPSTREAM_FETCH:-https://github.com/gastownhall/gascity.git}

# What is public already: our branches there, and upstream's releases.
git fetch -q --no-tags "$fetch" '+refs/heads/forgejo/*:refs/public/fork/*'
git fetch -q --no-tags "$upstream" '+refs/tags/v*:refs/public/upstream/*'

# grep ends with 0 for a match, 1 for none, and more for an error, such as a
# broken expression. An error must not pass for "none".
private() {
  local rc=0
  grep -aqiE -e "$PRIVATE_NAMES" <<<"$1" || rc=$?
  [ "$rc" -le 1 ] || { echo "::error::PRIVATE_NAMES isn't a valid expression"; exit 1; }
  return "$rc"
}

found=0
count=0
commits=$(git rev-list "$commit" --not --glob='refs/public/*')
for c in $commits; do
  count=$((count + 1))
  if private "$(git log -1 --format='%B' "$c")"; then
    echo "::error::${c:0:9}: a private name in the commit message"
    found=1
  fi
  # A merge commit is compared with all of its parents (-c): what one of them has
  # is public already, or is one of the other commits here. A line that no parent
  # has starts with one + for each parent.
  plus=$(git log -1 --format=%P "$c" | wc -w | tr -d ' ')
  [ "$plus" -gt 0 ] || plus=1
  files=$(git -c core.quotePath=false show -c --format= --name-only "$c")
  while IFS= read -r file; do
    [ -n "$file" ] || continue
    added=$(git show -c --format= --no-ext-diff --text "$c" -- ":(top,literal)$file" | grep -aE "^\+{$plus}" | tr -d '\0' || true)
    if private "$file" || private "$added"; then
      echo "::error::${c:0:9}: a private name in one of its files: $file"
      found=1
    fi
  done <<<"$files"
done
if [ "$found" != 0 ]; then
  echo "Nothing was sent to GitHub."
  exit 1
fi
echo "$count new commits, no private names"

if [ -n "${GH_PUSH_KEY:-}" ]; then
  # The key goes from the environment into an agent, never into a file.
  eval "$(ssh-agent -s)" >/dev/null
  trap 'ssh-agent -k >/dev/null' EXIT
  ssh-add -q - <<<"$GH_PUSH_KEY"
  # GitHub's key, from https://api.github.com/meta
  hosts=${RUNNER_TEMP:?}/github-known-hosts
  echo 'github.com ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl' >"$hosts"
  export GIT_SSH_COMMAND="ssh -F none -o StrictHostKeyChecking=yes -o UserKnownHostsFile=$hosts"
fi
# Only ever below forgejo/: none of upstream's workflows starts there.
# A push that changes nothing starts no run, so a commit that is sent again needs
# its branch gone first.
if [ "$(git rev-parse -q --verify "refs/public/fork/$name" || true)" = "$commit" ]; then
  git push -q "$push" ":refs/heads/forgejo/$name"
fi
git push -q "$push" "+$commit:refs/heads/forgejo/$name"
echo "sent ${commit:0:9} to forgejo/$name"
