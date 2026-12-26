#!/usr/bin/env bash
# Decide whether a failed Deploy run gets one automatic rerun of its failed
# macOS jobs (hk 11017). It reads only the API answers that
# .github/workflows/deploy-rerun.yml saved, so the table test in
# deploy_rerun_test.go runs it without GitHub.
#
# Usage: REPO=owner/name scripts/deploy-rerun-decide.sh EVIDENCE_DIR
#
# EVIDENCE_DIR holds:
#   run.json                   the Deploy run (GET repos/R/actions/runs/ID)
#   jobs.json                  its jobs (GET repos/R/actions/runs/ID/jobs)
#   main_head                  the sha of main, one line
#   logs/<job-id>.txt          the log of each job that did not succeed
#   annotations/<job-id>.json  that job's check-run annotations
# A file that is absent, empty or not the JSON it should be counts as unreadable.
#
# It prints two lines, rerun=yes or rerun=no and reason=<why>, and exits 0.
# Exit 2 is a usage error.
set -u

dir=${1:?usage: REPO=owner/name deploy-rerun-decide.sh EVIDENCE_DIR}
repo=${REPO:?REPO must name the repository as owner/name}

run="$dir/run.json"
jobs="$dir/jobs.json"
main_head_file="$dir/main_head"

decide() {
	printf 'rerun=%s\nreason=%s\n' "$1" "$2"
	exit 0
}

# runner_lost JOB_ID: true when the job's annotations say its runner was lost
# or its time limit ended.
runner_lost() {
	file="$dir/annotations/$1.json"
	[ -s "$file" ] || return 1
	jq -r '.[]? | .message // empty' "$file" 2>/dev/null |
		grep -qiE 'lost communication|shutdown signal|exceeded the maximum execution time|time limit'
}

if ! jq -e 'type == "object"' "$run" >/dev/null 2>&1; then
	decide no "the Deploy run object is unreadable"
fi
conclusion=$(jq -r '.conclusion // ""' "$run")
attempt=$(jq -r '.run_attempt // ""' "$run")
branch=$(jq -r '.head_branch // ""' "$run")
full_name=$(jq -r '.head_repository.full_name // ""' "$run")
run_sha=$(jq -r '.head_sha // ""' "$run")

case "$conclusion" in
	failure) ;;
	cancelled) decide no "the run was cancelled, and a cancelled run is never rerun" ;;
	*) decide no "the run concluded '${conclusion:-unknown}', not failure" ;;
esac
if [ "$attempt" != 1 ]; then
	decide no "run attempt is '${attempt:-unknown}', not 1: a rerun already happened"
fi
if [ "$branch" != main ]; then
	decide no "the run is of branch '${branch:-unknown}', not main"
fi
if [ "$full_name" != "$repo" ]; then
	decide no "the run is from '${full_name:-unknown}', not $repo"
fi
if [ -z "$run_sha" ]; then
	decide no "the run's head sha is unreadable"
fi
if [ ! -s "$main_head_file" ]; then
	decide no "main's head sha is unreadable"
fi
main_sha=$(head -n 1 "$main_head_file" | tr -d '[:space:]')
if [ "$run_sha" != "$main_sha" ]; then
	decide no "the run's sha $run_sha is no longer main's head $main_sha"
fi

if ! jq -e '(.jobs | type == "array") and (.total_count == (.jobs | length))' "$jobs" >/dev/null 2>&1; then
	decide no "the job list is unreadable or incomplete"
fi

# Every job that did not succeed, except the final deploy-ok job and skipped
# ones, must be a macOS job, and none may have failed by a test.
stalled=""
while IFS=$'\t' read -r job_id name job_conclusion; do
	base=${name%% \(*}
	case "$base" in
		macos | macos-shard) ;;
		*) decide no "job '$name' ended '${job_conclusion:-unknown}' and is not a macOS job" ;;
	esac
	log="$dir/logs/$job_id.txt"
	if [ -s "$log" ]; then
		if grep -q -- '--- FAIL' "$log"; then
			decide no "job '$name' failed a test (a --- FAIL line in its log)"
		fi
		if grep -q 'panic: test timed out' "$log"; then
			reason="$name timed out (panic: test timed out, no --- FAIL)"
		else
			reason="$name ended '${job_conclusion:-unknown}' with no test failure"
		fi
	elif [ "$job_conclusion" = cancelled ] || runner_lost "$job_id"; then
		reason="$name lost or stalled (log unreadable, conclusion '${job_conclusion:-unknown}')"
	else
		decide no "job '$name' log is unreadable and its conclusion is '${job_conclusion:-unknown}' with no runner-lost annotation"
	fi
	stalled="${stalled:+$stalled; }$reason"
done < <(jq -r '.jobs[] | select(.conclusion != "success" and .conclusion != "skipped" and .name != "post deploy-ok") | [.id, .name, (.conclusion // "")] | @tsv' "$jobs")

if [ -z "$stalled" ]; then
	decide no "no macOS job failed, so there is nothing to rerun"
fi
decide yes "rerun the failed jobs once: $stalled"
