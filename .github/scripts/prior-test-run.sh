#!/usr/bin/env bash
# Print the ID of a completed CI run on this PR that recorded a real pass
# with this key. With no evidence (including API errors), print nothing.
set -euo pipefail

key="$1"
[[ "$key" =~ ^[0-9a-f]{64}$ ]]
[[ "$PR" =~ ^[1-9][0-9]*$ && "$GITHUB_RUN_ID" =~ ^[1-9][0-9]*$ && "$HEAD_SHA" =~ ^[0-9a-f]{40}$ ]]

# Match the repository and PR as well as the workflow. The branch filter
# bounds the search, and the run ID excludes this run and later runs.
if ! runs="$(gh api --method GET "repos/$GITHUB_REPOSITORY/actions/workflows/ci.yml/runs" \
  -f event=pull_request -f status=completed -f branch="$HEAD_BRANCH" -F per_page=20 |
  jq -r --arg repo "$GITHUB_REPOSITORY" --argjson pr "$PR" --argjson current "$GITHUB_RUN_ID" '
    .workflow_runs[] |
    select(.event == "pull_request" and .status == "completed" and .id < $current
      and .head_repository.full_name == $repo
      and any(.pull_requests[]; .number == $pr and .base.ref == "main")) |
    [.id, .head_sha] | @tsv')"; then
  echo "Could not list earlier CI runs. Running the tests." >&2
  exit 0
fi

while IFS=$'\t' read -r run revision; do
  [[ "$run" =~ ^[1-9][0-9]*$ && "$revision" =~ ^[0-9a-f]{40}$ ]] || continue
  # Check the head GitHub actually ran. An earlier version of the PR that
  # changed the workflow or test code cannot supply evidence for this head.
  git merge-base --is-ancestor "$revision" "$HEAD_SHA" || continue
  git diff --quiet "$revision" "$HEAD_SHA" -- . ':(exclude)deploy/kustomize/base/kustomization.yaml' || continue
  # The record can succeed only after every suite ran and passed. The
  # latest record for this key wins, even if its tests failed or timed out.
  if ! conclusion="$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run/jobs?filter=latest&per_page=100" |
    jq -r --arg name "Tests for $key" '
      [.jobs[] | select(.name == $name)] |
      if length == 1 and .[0].status == "completed" then .[0].conclusion
      elif length == 0 then empty else "unknown" end
    ')"; then
    echo "Could not read tests in run $run. Running the tests." >&2
    exit 0
  fi
  case "$conclusion" in
    success) printf '%s\n' "$run"; exit 0 ;;
    "") continue ;;
    *) exit 0 ;;
  esac
done <<<"$runs"
