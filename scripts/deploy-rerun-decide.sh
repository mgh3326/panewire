#!/usr/bin/env bash
# Decide whether a failed Deploy run with at most three failed top-level tests,
# or a Deploy run that was lost or stalled, gets one automatic rerun of its
# failed macOS jobs. It reads only the API answers that
# .github/workflows/deploy-rerun.yml saved, so the table test in
# deploy_rerun_test.go runs it without GitHub.
#
# Usage: REPO=owner/name scripts/deploy-rerun-decide.sh EVIDENCE_DIR
#
# EVIDENCE_DIR holds:
#   run.json                   the Deploy run (GET repos/R/actions/runs/ID).
#                              Its display_title is "Deploy <candidate sha>",
#                              the run-name deploy.yml sets from the CI run
#                              that triggered it. The run's head_sha is not the
#                              candidate and is not read.
#   jobs.json                  its jobs (GET repos/R/actions/runs/ID/jobs)
#   main_head                  the sha of main, one line
#   logs/<job-id>.txt          the log of each job that did not succeed
#   annotations/<job-id>.json  that job's check-run annotations
# A file that is absent, empty or not the JSON it should be counts as unreadable.
#
# A cancelled run reruns only when every job that did not succeed is a macOS
# job whose annotations say its time limit ended or its runner was lost. A
# manual cancel, or a run superseded by a newer commit, carries no such
# annotation and is refused. Failed runs may rerun when every unsuccessful job
# has a failed test or positive stall evidence. A DATA RACE or more than three
# distinct failed top-level tests refuses; plain build and vet failures refuse.
#
# It prints rerun=yes|no, reason=<why>, and failed_tests=<sorted names>.
# Test names contain only ASCII letters, digits and underscore.
# Exit 2 is a usage error.
set -u

dir=${1:?usage: REPO=owner/name deploy-rerun-decide.sh EVIDENCE_DIR}
repo=${REPO:?REPO must name the repository as owner/name}

run="$dir/run.json"
jobs="$dir/jobs.json"
main_head_file="$dir/main_head"

decide() {
	printf 'rerun=%s\nreason=%s\nfailed_tests=%s\n' "$1" "$2" "${3:-}"
	exit 0
}

# failed_test_names LOG: identify Go test names, discard subtest suffixes, and
# accept only the safe identifier alphabet. Log contents remain data.
failed_test_names() {
	while IFS= read -r line || [ -n "$line" ]; do
		case "$line" in
			$'\xEF\xBB\xBF'*) line=${line#$'\xEF\xBB\xBF'} ;;
		esac
		if [[ "$line" =~ ^([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z\ )?---\ FAIL:\ (Test[A-Za-z0-9_]*)(/[^[:space:]]*)?\  ]]; then
			printf '%s\n' "${BASH_REMATCH[2]}"
		fi
	done < "$1" | sort -u
}

# runner_lost JOB_ID: true when the job's annotations say its time limit ended
# or its runner was lost.
runner_lost() {
	file="$dir/annotations/$1.json"
	[ -s "$file" ] || return 1
	jq -r '.[]? | .message // empty' "$file" 2>/dev/null |
		grep -qiE 'exceeded the maximum execution time|lost communication|shutdown signal'
}

if ! jq -e 'type == "object"' "$run" >/dev/null 2>&1; then
	decide no "the Deploy run object is unreadable"
fi
conclusion=$(jq -r '.conclusion // ""' "$run")
attempt=$(jq -r '.run_attempt // ""' "$run")
branch=$(jq -r '.head_branch // ""' "$run")
full_name=$(jq -r '.head_repository.full_name // ""' "$run")
title=$(jq -r '.display_title // ""' "$run")
candidate=$(printf '%s\n' "$title" | sed -n 's/^Deploy \([0-9a-f]\{40\}\)$/\1/p')

case "$conclusion" in
	failure | cancelled) ;;
	*) decide no "the run concluded '${conclusion:-unknown}', not failure or cancelled" ;;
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
if [ -z "$candidate" ]; then
	decide no "the candidate sha is unreadable from the run name '$title'"
fi
if [ ! -s "$main_head_file" ]; then
	decide no "main's head sha is unreadable"
fi
main_sha=$(head -n 1 "$main_head_file" | tr -d '[:space:]')
if [ "$candidate" != "$main_sha" ]; then
	decide no "the candidate sha $candidate is no longer main's head $main_sha"
fi

if ! jq -e '(.jobs | type == "array") and (.total_count == (.jobs | length))' "$jobs" >/dev/null 2>&1; then
	decide no "the job list is unreadable or incomplete"
fi

# Every job that did not succeed, except the final deploy-ok job and skipped
# ones, must be a macOS job. A failed run can contain test failures and stalls.
stalled=""
failed_tests=""
while IFS=$'\t' read -r job_id name job_conclusion; do
	base=${name%% \(*}
	case "$base" in
		macos | macos-shard) ;;
		*) decide no "job '$name' ended '${job_conclusion:-unknown}' and is not a macOS job" ;;
	esac
	log="$dir/logs/$job_id.txt"
	timed=no
	if [ -s "$log" ] && grep -qE 'panic: test timed out|has timed out after' "$log"; then
		timed=yes
	fi
	lost=no
	if runner_lost "$job_id"; then
		lost=yes
	fi
	tests=""
	has_fail=no
	if [ -s "$log" ]; then
		if grep -q 'DATA RACE' "$log"; then
			decide no "job '$name' log contains DATA RACE"
		fi
		if grep -q -- '--- FAIL' "$log"; then
			has_fail=yes
		fi
		tests=$(failed_test_names "$log")
		if [ "$has_fail" = yes ] && [ -z "$tests" ]; then
			decide no "job '$name' log has an unparseable --- FAIL line"
		fi
	fi

	if [ "$conclusion" = cancelled ]; then
		if [ -n "$tests" ]; then
			decide no "job '$name' failed a test (a --- FAIL line in its log)"
		fi
		if [ "$lost" != yes ]; then
			decide no "the run was cancelled and job '$name' carries no time-limit or runner-lost annotation, so this is a manual cancel or a superseded run"
		fi
		reason="$name lost or stalled (run cancelled, job annotated)"
	elif [ -n "$tests" ]; then
		while IFS= read -r test_name; do
			[ -n "$test_name" ] || continue
			case ",$failed_tests," in
				*,"$test_name",*) ;;
				*) failed_tests="${failed_tests:+$failed_tests,}$test_name" ;;
			esac
		done <<EOF
$tests
EOF
		reason=""
	elif [ "$timed" = yes ]; then
		reason="$name lost or stalled (panic: test timed out, no --- FAIL)"
	elif [ "$lost" = yes ]; then
		reason="$name lost or stalled (runner-lost or time-limit annotation)"
	elif [ ! -s "$log" ] && [ "$job_conclusion" = cancelled ]; then
		reason="$name lost or stalled (log unreadable, job cancelled)"
	elif [ ! -s "$log" ]; then
		decide no "job '$name' log is unreadable, its conclusion is '${job_conclusion:-unknown}', and it has no runner-lost annotation"
	else
		decide no "job '$name' has no positive stall evidence (no test timeout, no time-limit or runner-lost annotation)"
	fi
	if [ -n "$reason" ]; then
		stalled="${stalled:+$stalled; }$reason"
	fi
done < <(jq -r '.jobs[] | select(.conclusion != "success" and .conclusion != "skipped" and .name != "post deploy-ok") | [.id, .name, (.conclusion // "")] | @tsv' "$jobs")

if [ -n "$failed_tests" ]; then
	failed_tests=$(printf '%s\n' "$failed_tests" | tr ',' '\n' | sort -u | paste -sd, -)
	count=$(printf '%s\n' "$failed_tests" | tr ',' '\n' | sed '/^$/d' | wc -l | tr -d '[:space:]')
	if [ "$count" -gt 3 ]; then
		decide no "run failed $count distinct top-level tests, maximum is 3" "$failed_tests"
	fi
	reason="failed top-level tests: $failed_tests"
	if [ -n "$stalled" ]; then
		reason="$reason; $stalled"
	fi
	decide yes "rerun the failed jobs once: $reason" "$failed_tests"
fi

if [ -z "$stalled" ]; then
	decide no "no macOS job failed, so there is nothing to rerun"
fi
decide yes "rerun the failed jobs once: $stalled"
