#!/usr/bin/env bash
# Logic for the "PR Gate Precheck" and "PR Gate" jobs in precommit.yml.
#
#   pr_gate.sh precheck   decide which gates the latest push needs; when it changes code (and
#                         skipping is enabled) cancel the runs it supersedes
#   pr_gate.sh report     report the state of every required gate, each taken from the newest run
#                         that executed it, among the commits with the same code as the PR head
#
# Level of a change between two commits (.github/scripts/pr_gate_level.py), lowest to highest:
#   none     only skippable files: runs only "Check linting"
#   docs     also files under docs/: adds "Build Doc"
#   doctest  also docstring, comment or formatting changes to src/ Python files: adds type
#            checking, the wheel build and the doctest jobs
#   code     anything else: runs everything
# Two commits have the same code state when the change between them is below "code".
#
# Skippable files: .github/pr_gate_skip_files.txt on the PR's base branch (so a PR cannot widen its
# own list), one repo-relative FILE path per line, compared as exact paths: a directory never
# matches. The list file itself is never skippable. No base branch, no list file or an API error:
# the list is empty, so nothing is skippable.
#
# Reusing results: a gate skipped in a run because the push did not need it is taken from an
# older run. That is safe because every push that needs a gate runs it, so the newest run that
# executed it has seen its inputs. A gate skipped because a job it depends on failed ("Check
# linting" or "Build Wheel File" not green) is a failure, and "Check linting" must always run.
#
# A run belongs to a PR when its title starts with "PR #<number>: " (run-name in precommit.yml);
# a commit can be in several PRs, and only this PR's runs are reused or cancelled.
#
# Needs a git checkout of the repository (commits are fetched with --depth=1, blobs on demand).
# Required env: GH_TOKEN, GITHUB_REPOSITORY, HEAD_SHA (PR head commit).
# precheck env: EVENT_NAME, EVENT_ACTION, BEFORE, SKIP_ENABLED, GITHUB_RUN_ID, PR_NUMBER,
#               HEAD_REF, HEAD_REPO, BASE_REF
# report env:   PR_NUMBER, BASE_REF, GITHUB_RUN_ID, optional PR_GATE_REQUIRED_CHECKS (newline or
#               comma separated; overrides branch protection, needed once "PR Gate" is the only
#               required check), optional PR_GATE_TIMEOUT_MIN (default 90)
set -euo pipefail

MODE="${1:?usage: pr_gate.sh precheck|report}"
repo="${GITHUB_REPOSITORY:?}"
head_sha="${HEAD_SHA:?}"
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"
output="${GITHUB_OUTPUT:-/dev/null}"

SKIP_FILE=".github/pr_gate_skip_files.txt"
LEVEL_SCRIPT="$(dirname "${BASH_SOURCE[0]}")/pr_gate_level.py"

# Writes the skippable paths, one per line, to the file $SKIP_LIST.
load_skip_list() {
  local raw
  SKIP_LIST=$(mktemp)
  [[ -n "${BASE_REF:-}" ]] || return 0
  if raw=$(gh api -H "Accept: application/vnd.github.raw" \
      "repos/$repo/contents/$SKIP_FILE?ref=$BASE_REF" 2>&1); then
    printf '%s\n' "$raw" | sed 's/\r//; s/^[[:space:]]*//; s/[[:space:]]*$//' \
      | grep -v '^$' | grep -vxF -- "$SKIP_FILE" > "$SKIP_LIST" || true
  elif ! grep -q "HTTP 404" <<< "$raw"; then
    echo "::warning::could not read $SKIP_FILE from $BASE_REF; nothing is skippable"
  fi
}

# Prints the level of the change from commit $1 to commit $2; "code" on any failure.
change_level() {
  local key="$1..$2" lvl
  if [[ -n "${LEVEL_CACHE:-}" ]] && lvl=$(grep -m1 "^$key " "$LEVEL_CACHE" | cut -d' ' -f2) \
      && [[ -n "$lvl" ]]; then
    echo "$lvl"
    return 0
  fi
  if git fetch --no-tags --quiet --depth=1 --filter=blob:none origin "$1" "$2" > /dev/null 2>&1; then
    lvl=$(python3 "$LEVEL_SCRIPT" "$SKIP_LIST" "$1" "$2" 2> /dev/null || true)
  fi
  case "${lvl:-}" in
    none | docs | doctest) ;;
    *) lvl=code ;;
  esac
  [[ -n "${LEVEL_CACHE:-}" ]] && echo "$key $lvl" >> "$LEVEL_CACHE"
  echo "$lvl"
}

cancel_superseded() {
  local id
  while read -r id; do
    [[ -n "$id" ]] || continue
    echo "cancelling superseded run $id"
    gh api -X POST "repos/$repo/actions/runs/$id/cancel" > /dev/null || echo "::warning::could not cancel run $id"
  done < <(gh api "repos/$repo/actions/workflows/precommit.yml/runs?event=pull_request&per_page=100" \
    --jq ".workflow_runs[] | select(.head_branch == \"${HEAD_REF:?}\"
      and .head_repository.full_name == \"${HEAD_REPO:?}\"
      and (.display_title | startswith(\"PR #${PR_NUMBER:?}: \"))
      and (.status == \"in_progress\" or .status == \"queued\" or .status == \"waiting\" or .status == \"pending\")
      and .id < ${GITHUB_RUN_ID:?}) | .id" || true)
}

precheck() {
  local level=code run_level cancelled=false out st nf
  if [[ "${EVENT_NAME:-}" == "pull_request" && "${EVENT_ACTION:-}" == "synchronize" \
        && -n "${BEFORE:-}" && ! "${BEFORE}" =~ ^0+$ && "${GITHUB_RUN_ATTEMPT:-1}" == "1" ]]; then
    # Only a fast-forward push that changes files can be below "code". An empty push, a
    # force-push, a re-run (same payload, must really test) or any API error is treated as code.
    out=$(gh api "repos/$repo/compare/$BEFORE...$head_sha" \
      --jq '[.status, ((.files // []) | length)] | @tsv' 2>/dev/null || true)
    IFS=$'\t' read -r st nf <<< "$out"
    if [[ "$st" == "ahead" && "${nf:-0}" -ge 1 ]]; then
      level=$(change_level "$BEFORE" "$head_sha")
    fi
  fi
  run_level="$level"
  [[ "${SKIP_ENABLED:-}" == "true" ]] || run_level=code
  # A push with code supersedes every older run of this PR; any other push supersedes none.
  if [[ "$level" == "code" && "${SKIP_ENABLED:-}" == "true" && "${EVENT_NAME:-}" == "pull_request" ]]; then
    cancel_superseded
    cancelled=true
  fi
  echo "level=$level run_level=$run_level"
  {
    echo "level=$level"
    echo "run_docs=$([[ "$run_level" != "none" ]] && echo true || echo false)"
    echo "run_doctest=$([[ "$run_level" == "doctest" || "$run_level" == "code" ]] && echo true || echo false)"
    echo "run_code=$([[ "$run_level" == "code" ]] && echo true || echo false)"
  } >> "$output"
  {
    echo "### PR Gate Precheck"
    echo "- level of the latest push: \`$level\`"
    echo "- skippable files (from \`$SKIP_FILE\` on \`${BASE_REF:-<no base>}\`): $(paste -sd, "$SKIP_LIST" | sed 's/,/, /g')"
    echo "- skipping enabled (\`PR_GATE_SKIP_ENABLED\`): \`${SKIP_ENABLED:-unset}\`"
    echo "- gates run for level: \`$run_level\`"
    echo "- superseded runs cancelled by this job: \`$cancelled\`"
  } >> "$summary"
}

# Prints the id of this PR's newest precommit run for a commit (empty when none).
run_for() {
  if [[ "$1" == "$head_sha" ]]; then
    echo "${GITHUB_RUN_ID:?}"
    return 0
  fi
  gh api --paginate "repos/$repo/actions/workflows/precommit.yml/runs?head_sha=$1&event=pull_request&per_page=100" \
    --jq ".workflow_runs[] | select(.display_title | startswith(\"PR #${PR_NUMBER:?}: \")) | [.created_at, .id] | @tsv" \
    | sort | tail -n 1 | cut -f2
}

# Prints "<state>\t<url>" for gate $1 at commit $2 from the files written by resolve_at, or
# nothing when that commit cannot vouch for the gate. state: pass|fail(...)|pending.
gate_at() {
  local name="$1" status conclusion url line
  line=$(awk -F'\t' -v n="$name" '$1 == n' "$JOBS" | head -n 1)
  if [[ -n "$line" ]]; then
    IFS=$'\t' read -r _ status conclusion url <<< "$line"
    if [[ "$status" != "completed" ]]; then printf 'pending\t%s\n' "$url"
    elif [[ "$conclusion" == "success" ]]; then printf 'pass\t%s\n' "$url"
    elif [[ "$conclusion" != "skipped" ]]; then printf 'fail(%s)\t%s\n' "$conclusion" "$url"
    elif [[ "$name" == "Check linting" || "$DEPS" == "failed" ]]; then printf 'fail(skipped)\t%s\n' "$url"
    elif [[ "$DEPS" == "pending" ]]; then printf 'pending\t%s\n' "$url"
    fi
    return 0
  fi
  # Not a job of the run: a check-run (skipped ones cannot vouch) or a commit status of the commit.
  line=$(awk -F'\t' -v n="$name" '$1 == n && $3 != "skipped"' "$CHECKS" | head -n 1)
  if [[ -n "$line" ]]; then
    IFS=$'\t' read -r _ status conclusion url <<< "$line"
    if [[ "$status" != "completed" ]]; then printf 'pending\t%s\n' "$url"
    elif [[ "$conclusion" == "success" || "$conclusion" == "neutral" ]]; then printf 'pass\t%s\n' "$url"
    else printf 'fail(%s)\t%s\n' "$conclusion" "$url"; fi
    return 0
  fi
  line=$(awk -F'\t' -v n="$name" '$1 == n' "$STATUSES" | head -n 1)
  if [[ -n "$line" ]]; then
    IFS=$'\t' read -r _ status url <<< "$line"
    case "$status" in
      success) printf 'pass\t%s\n' "$url" ;;
      pending) printf 'pending\t%s\n' "$url" ;;
      *) printf 'fail(%s)\t%s\n' "$status" "$url" ;;
    esac
    return 0
  fi
  # A skipped matrix job is reported under its unexpanded name, so a missing job is a skipped one.
  if [[ -n "$RUN" && "$DEPS" == "failed" ]]; then printf 'fail(skipped)\t-\n'
  elif [[ -n "$RUN" && "$DEPS" == "pending" ]]; then printf 'pending\t-\n'
  fi
}

# Resolves the unresolved gates (file $UNRESOLVED) at commit $1: appends
# "name\tstate\turl\tcommit" to $GATES and removes them from $UNRESOLVED.
resolve_at() {
  local sha="$1" name res lint build still
  RUN=$(run_for "$sha") || return 1
  : > "$JOBS"
  if [[ -n "$RUN" ]]; then
    gh api --paginate "repos/$repo/actions/runs/$RUN/jobs?per_page=100" \
      --jq '.jobs[] | [.name, .status, (.conclusion // "-"), (.html_url // "-")] | @tsv' > "$JOBS" || return 1
  fi
  gh api --paginate "repos/$repo/commits/$sha/check-runs?per_page=100" \
    --jq '.check_runs[] | [.name, .status, (.conclusion // "-"), (.html_url // "-")] | @tsv' > "$CHECKS" || return 1
  gh api "repos/$repo/commits/$sha/status" \
    --jq '.statuses[] | [.context, .state, (.target_url // "-")] | @tsv' > "$STATUSES" || return 1
  # Whether the jobs every other job depends on let the run skip a gate only because the push
  # did not need it: ok, failed or pending.
  lint=$(awk -F'\t' '$1 == "Check linting" { print $2 "/" $3; exit }' "$JOBS")
  build=$(awk -F'\t' '$1 == "Build Wheel File" { print $2 "/" $3; exit }' "$JOBS")
  if [[ "$lint" == "completed/success" && ( "$build" == "completed/success" || "$build" == "completed/skipped" ) ]]; then
    DEPS=ok
  elif [[ "$lint" == completed/* && "$lint" != "completed/success" ]] || [[ "$build" == completed/* && "$build" != "completed/success" && "$build" != "completed/skipped" ]] || [[ -z "$lint" ]]; then
    DEPS=failed
  else
    DEPS=pending
  fi
  still=$(mktemp)
  while read -r name; do
    [[ -n "$name" ]] || continue
    res=$(gate_at "$name")
    if [[ -n "$res" ]]; then
      printf '%s\t%s\t%s\n' "$name" "$res" "$sha" >> "$GATES"
    else
      echo "$name" >> "$still"
    fi
  done < "$UNRESOLVED"
  mv "$still" "$UNRESOLVED"
}

# Walks first-parent from the PR head over the commits with the same code state, resolving each
# required gate at the newest commit whose run vouches for it. Gates still unresolved are
# "missing". Fails on any API failure or inconsistent data so the gate fails instead of passing.
resolve_gates() {
  local commits sha parent
  commits=$(gh api --paginate "repos/$repo/pulls/${PR_NUMBER:?}/commits?per_page=100" --jq '.[].sha') || return 1
  [[ -n "$commits" ]] || return 1
  # The PR head must be the newest commit in the list, otherwise the list is stale or wrong.
  [[ "$(printf '%s\n' "$commits" | tail -n 1)" == "$head_sha" ]] || return 1
  # Passed and failed gates are final; only pending and missing ones are resolved again.
  awk -F'\t' '$2 != "pending" && $2 != "missing"' "$GATES" > "$UNRESOLVED.final" || true
  mv "$UNRESOLVED.final" "$GATES"
  grep -vxF -f <(cut -f1 "$GATES") "$REQ" > "$UNRESOLVED" || true
  sha="$head_sha"
  while [[ -s "$UNRESOLVED" ]]; do
    if [[ "$sha" != "$head_sha" && "$(change_level "$sha" "$head_sha")" == "code" ]]; then
      break # different code state: no older commit can vouch for the head
    fi
    resolve_at "$sha" || return 1
    [[ -s "$UNRESOLVED" ]] || break
    parent=$(grep -m1 "^$sha " "$PARENTS" | cut -d' ' -f2 || true)
    if [[ -z "$parent" ]]; then
      parent=$(gh api "repos/$repo/commits/$sha" --jq '.parents[0].sha // ""') || return 1
      echo "$sha $parent" >> "$PARENTS"
    fi
    # Left the PR: nothing older belongs to it.
    if [[ -z "$parent" ]] || ! grep -qx "$parent" <<< "$commits"; then
      break
    fi
    sha="$parent"
  done
  while read -r name; do
    if [[ -n "$name" ]]; then printf '%s\tmissing\t-\t-\n' "$name" >> "$GATES"; fi
  done < "$UNRESOLVED"
  return 0
}

# True when the whole PR only adds/modifies skippable files (nothing to gate).
pr_only_skippable() {
  local files
  files=$(gh api --paginate "repos/$repo/pulls/${PR_NUMBER:?}/files?per_page=100" \
    --jq '.[] | [.filename, .status] | @tsv') || return 1
  [[ -n "$files" ]] || return 1
  while IFS=$'\t' read -r name status; do
    grep -qxF -- "$name" "$SKIP_LIST" && [[ "$status" == "added" || "$status" == "modified" ]] || return 1
  done <<< "$files"
}

# One required check name per line. Excludes this gate's own jobs. Fails on API errors.
required_checks() {
  local raw
  if [[ -n "${PR_GATE_REQUIRED_CHECKS:-}" ]]; then
    raw=$(printf '%s\n' "$PR_GATE_REQUIRED_CHECKS" | tr ',' '\n')
  else
    raw=$(gh api "repos/$repo/branches/${BASE_REF:?}" \
      --jq '.protection.required_status_checks.contexts[]?') || return 1
  fi
  printf '%s\n' "$raw" | sed 's/^ *//;s/ *$//' | grep -v '^$' \
    | grep -vxF -e "PR Gate" -e "PR Gate Precheck" || true
}

fail_report() {
  echo "::error::PR Gate: $1"
  {
    echo "### PR Gate"
    echo "**Result: FAIL** ($1)"
  } >> "$summary"
  return 1
}

report() {
  local timeout_min deadline pending failed name state url sha
  timeout_min="${PR_GATE_TIMEOUT_MIN:-90}"
  GATES=$(mktemp)
  REQ=$(mktemp)
  UNRESOLVED=$(mktemp)
  JOBS=$(mktemp)
  CHECKS=$(mktemp)
  STATUSES=$(mktemp)
  LEVEL_CACHE=$(mktemp)
  PARENTS=$(mktemp)

  required_checks > "$REQ" || { fail_report "could not read the required checks (GitHub API failure)"; return 1; }
  [[ -s "$REQ" ]] || { fail_report "the list of required checks is empty; set the PR_GATE_REQUIRED_CHECKS repo variable"; return 1; }

  deadline=$(( $(date +%s) + timeout_min * 60 ))
  while true; do
    resolve_gates || { fail_report "could not read gate state from the GitHub API or the commit list"; return 1; }
    pending=$(awk -F'\t' '$2 == "pending" || $2 == "missing"' "$GATES" | wc -l)
    if [[ "$pending" -gt 0 ]] && ! awk -F'\t' '$2 != "missing"' "$GATES" | grep -q . && pr_only_skippable; then
      {
        echo "### PR Gate"
        echo "This PR only changes skippable files ($SKIP_FILE), so there is no code to gate."
      } | tee -a "$summary"
      return 0
    fi
    if [[ "$pending" -eq 0 || "$(date +%s)" -ge "$deadline" ]]; then
      break
    fi
    echo "$pending required gate(s) still pending, waiting..."
    sleep 60
  done

  failed=0
  {
    echo "### PR Gate"
    echo "Each required gate is taken from the newest run that executed it, among the commits with the same code as the head \`$head_sha\`."
    echo
    echo "| Gate | State | Tested commit | Link |"
    echo "|---|---|---|---|"
  } >> "$summary"
  while IFS=$'\t' read -r name state url sha; do
    [[ "$state" == "pass" ]] || failed=$((failed + 1))
    [[ "$sha" == "-" ]] && sha=""
    [[ "$url" == "-" ]] && url=""
    echo "| $name | $state | ${sha:+\`${sha:0:10}\`} | ${url:+[link]($url)} |" >> "$summary"
  done < "$GATES"

  rm -f "$GATES" "$REQ" "$UNRESOLVED" "$JOBS" "$CHECKS" "$STATUSES" "$LEVEL_CACHE" "$PARENTS"
  if [[ "$failed" -gt 0 ]]; then
    echo "::error::PR Gate: $failed required gate(s) are not green (see job summary)."
    echo "**Result: FAIL** ($failed required gate(s) not green)" >> "$summary"
    return 1
  fi
  echo "**Result: PASS**" >> "$summary"
}

load_skip_list

case "$MODE" in
  precheck) precheck ;;
  report) report ;;
  *) echo "unknown mode: $MODE" >&2; exit 2 ;;
esac
