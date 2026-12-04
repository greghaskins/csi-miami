#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
export GITHUB_REPOSITORY=owner/repo GITHUB_RUN_ID=25 PR=7 HEAD_BRANCH=feature HEAD_SHA=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
key="$(printf '%064d' 1)"
export key mode

# Stand in for the API. The newest runs are this run, a fork, a different
# PR on the same branch, an in-progress run, and a different workflow.
# Only 21 and 20 are eligible.
gh() {
  case "$*" in
    *"/workflows/ci.yml/runs "*)
      [ "$mode" != unavailable ] || return 1
      cat <<'JSON'
{
  "workflow_runs": [
    {"id":25,"head_sha":"0000000000000000000000000000000000000025","event":"pull_request","status":"completed","head_repository":{"full_name":"owner/repo"},"pull_requests":[{"number":7,"base":{"ref":"main"}}]},
    {"id":24,"head_sha":"0000000000000000000000000000000000000024","event":"pull_request","status":"completed","head_repository":{"full_name":"fork/repo"},"pull_requests":[{"number":7,"base":{"ref":"main"}}]},
    {"id":23,"head_sha":"0000000000000000000000000000000000000023","event":"pull_request","status":"completed","head_repository":{"full_name":"owner/repo"},"pull_requests":[{"number":8,"base":{"ref":"main"}}]},
    {"id":19,"head_sha":"0000000000000000000000000000000000000019","event":"pull_request","status":"completed","head_repository":{"full_name":"owner/repo"},"pull_requests":[{"number":7,"base":{"ref":"main"}}]},
    {"id":22,"head_sha":"0000000000000000000000000000000000000022","event":"pull_request","status":"in_progress","head_repository":{"full_name":"owner/repo"},"pull_requests":[{"number":7,"base":{"ref":"main"}}]},
    {"id":21,"head_sha":"0000000000000000000000000000000000000021","event":"pull_request","status":"completed","head_repository":{"full_name":"owner/repo"},"pull_requests":[{"number":7,"base":{"ref":"main"}}]},
    {"id":20,"head_sha":"0000000000000000000000000000000000000020","event":"pull_request","status":"completed","conclusion":"failure","head_repository":{"full_name":"owner/repo"},"pull_requests":[{"number":7,"base":{"ref":"main"}}]}
  ]
}
JSON
      ;;
    *"/runs/21/jobs?"*)
      case "$mode" in
        failed) printf '{"jobs":[{"name":"Tests for %s","status":"completed","conclusion":"skipped"}]}\n' "$key" ;;
        mismatch) printf '{"jobs":[{"name":"Tests for another key","status":"completed","conclusion":"success"}]}\n' ;;
        *) printf '{"jobs":[{"name":"Tests reused","status":"completed","conclusion":"skipped"}]}\n' ;;
      esac
      ;;
    *"/runs/20/jobs?"*)
      if [ "$mode" = mismatch ]; then
        printf '{"jobs":[{"name":"Tests for another key","status":"completed","conclusion":"success"}]}\n'
      else
        printf '{"jobs":[{"name":"Tests for %s","status":"completed","conclusion":"success"}]}\n' "$key"
      fi
      ;;
    *) printf '{"jobs":[{"name":"Tests for %s","status":"completed","conclusion":"success"}]}\n' "$key" ;;
  esac
}
git() {
  case "$*" in
    "diff --quiet 0000000000000000000000000000000000000019 "*) return 1 ;;
    *) return 0 ;;
  esac
}
export -f gh git

mode=match
got="$(./prior-test-run.sh "$key")"
[ "$got" = 20 ] || { echo "expected a passing run, got '$got'" >&2; exit 1; }

for mode in failed mismatch unavailable; do
  got="$(./prior-test-run.sh "$key")"
  [ -z "$got" ] || { echo "$mode: expected fresh tests, got '$got'" >&2; exit 1; }
done
