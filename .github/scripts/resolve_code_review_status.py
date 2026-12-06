#!/usr/bin/env python3
"""Resolve the SHA-wide code-review status from PR/base-specific sources."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path


SOURCE_CONTEXT_RE = re.compile(
    r"code-review/source/(?:automated|local|skip)/pr-(\d+)/base-([0-9a-fA-F]{40})"
)
SHA_RE = re.compile(r"[0-9a-fA-F]{40}")


class ResolutionError(ValueError):
    """The supplied GitHub API data cannot be resolved safely."""


@dataclass(frozen=True)
class Resolution:
    state: str
    description: str
    target_url: str = ""


def list_reviews(helper, repository, number):
    command = [sys.executable, helper, "api", "--paginate", "--slurp",
               f"repos/{repository}/pulls/{number}/reviews?per_page=100"]
    pages = json.loads(subprocess.check_output(command, text=True))
    return [review for page in pages for review in page]


def completed_counts(pr, description):
    return re.fullmatch(rf"Review completed for PR #{pr}: P0=(0|[1-9][0-9]*), P1=(0|[1-9][0-9]*)\.",
                        description)


def cloud_requests(statuses, repo_url):
    # A rerun reuses the same durable request. Order distinct runs by the
    # first pending status each one wrote, regardless of API page order.
    first = {}
    workflow_run = re.compile(re.escape(repo_url) + r"/actions/runs/[1-9][0-9]*")
    for item in statuses:
        if (isinstance(item, dict) and item.get("state") == "pending"
                and re.fullmatch(r"code-review/source/automated/pr-[1-9][0-9]*/base-[0-9a-f]{40}", item.get("context") or "")
                and (item.get("creator") or {}).get("login") == "github-actions[bot]"
                and workflow_run.fullmatch(item.get("target_url") or "")):
            key = (item["context"], item["target_url"])
            if key not in first or item["id"] < first[key]["id"]:
                first[key] = item
    latest = {}
    for (context, _), item in first.items():
        # Legacy dispatchers submitted before polling. A poll was never proof
        # that every subsequent submission had registered a pending status.
        if item.get("description") != "Waiting for the cloud review receipt.":
            continue
        if context not in latest or item["id"] > latest[context]["id"]:
            latest[context] = item
    return first, latest


def cloud_sources(statuses, repo_url, requests_by_run, requests):
    bot = os.getenv("DORIS_REVIEW_APP_BOT")
    receipts = {}
    for item in statuses:
        if not isinstance(item, dict) or not bot or (item.get("creator") or {}).get("login") != bot:
            continue
        match = re.fullmatch(r"code-review/cloud/([1-9][0-9]*)/pr-([1-9][0-9]*)/base-([0-9a-f]{40})",
                             item.get("context") or "")
        if not match or item.get("state") not in ("failure", "success", "error"):
            continue
        run, pr, base = match.groups()
        context = f"code-review/source/automated/pr-{pr}/base-{base}"
        run_url = f"{repo_url}/actions/runs/{run}"
        key = (context, run_url)
        latest = requests.get(context)
        if item["state"] == "error":
            # Operational failures belong to their submission, even on retry.
            origin = requests_by_run.get(key)
            if (origin and (not latest or latest["target_url"] == run_url) and item.get("target_url") == run_url
                    and item.get("description") == f"Cloud review failed before a verdict for PR #{pr}."):
                receipts.setdefault(key, dict(item, id=origin["id"], context=context))
            continue
        if item["state"] == "success" and latest and latest["target_url"] != run_url:
            continue
        if not re.fullmatch(re.escape(f"{repo_url}/pull/{pr}#pullrequestreview-") + r"[1-9][0-9]*",
                            item.get("target_url") or ""):
            continue
        description = item.get("description") or ""
        counts = completed_counts(pr, description)
        if counts:
            expected = "success" if counts.groups() == ("0", "0") else "failure"
        elif re.fullmatch(rf"Review did not converge after 3 rounds for PR #{pr}: "
                          r"P0=(0|[1-9][0-9]*), P1=(0|[1-9][0-9]*)\.", description):
            expected = "failure"
        else:
            continue
        if item["state"] != expected:
            continue
        if key not in receipts or receipts[key]["state"] == "error" or item["id"] < receipts[key]["id"]:
            receipts[key] = dict(item, context=context)
    return receipts


def resolve_status(
    pulls: list[object], statuses: list[object], *, head_sha: str, repo_url: str = "", reviews_for_pr=None
) -> Resolution:
    if SHA_RE.fullmatch(head_sha) is None:
        raise ResolutionError("head SHA is not a full SHA")

    open_contexts: set[tuple[int, str]] = set()
    for item in pulls:
        if not isinstance(item, dict) or item.get("state") != "open":
            continue
        head = item.get("head")
        base = item.get("base")
        if not isinstance(head, dict) or not isinstance(base, dict):
            raise ResolutionError("pull request is missing head or base information")
        pull_head = head.get("sha")
        base_sha = base.get("sha")
        number = item.get("number")
        if not isinstance(pull_head, str) or not isinstance(base_sha, str):
            raise ResolutionError("pull request head or base SHA is invalid")
        if pull_head.casefold() != head_sha.casefold():
            continue
        if not isinstance(number, int) or SHA_RE.fullmatch(base_sha) is None:
            raise ResolutionError("pull request number or base SHA is invalid")
        open_contexts.add((number, base_sha.casefold()))

    if not open_contexts:
        return Resolution(
            "pending", f"No open pull request currently uses {head_sha[:12]}."
        )

    requests_by_run, requests = cloud_requests(statuses, repo_url)
    receipts = cloud_sources(statuses, repo_url, requests_by_run, requests)
    receipt_ids = {receipt["id"] for receipt in receipts.values()}
    latest_by_context: dict[str, dict[str, object]] = {}
    for item in [*statuses, *receipts.values()]:
        if not isinstance(item, dict):
            raise ResolutionError("commit status entry is invalid")
        context = item.get("context")
        status_id = item.get("id")
        state = item.get("state")
        if not isinstance(context, str) or not isinstance(status_id, int):
            raise ResolutionError("commit status context or id is invalid")
        if not isinstance(state, str):
            raise ResolutionError("commit status state is invalid")
        # Replaying an old submission must not reset a newer request on the
        # same snapshot. Keep legacy non-run URLs and verified blockers intact.
        latest = requests.get(context)
        # The async dispatcher completes its automated source only through
        # a verified cloud receipt. A rerun of the old poller can repost its PASS.
        if latest and state == "success" and status_id not in receipt_ids:
            continue
        if (latest and state in ("pending", "error")
                and (item.get("creator") or {}).get("login") == "github-actions[bot]"
                and (context, item.get("target_url")) in requests_by_run
                and item["target_url"] != latest["target_url"]):
            continue
        # A cached running response may arrive after this run's terminal receipt.
        terminal = receipts.get((context, item.get("target_url")))
        if state in ("pending", "error") and terminal and item is not terminal:
            continue
        previous = latest_by_context.get(context)
        if previous is None or status_id > int(previous["id"]):
            latest_by_context[context] = item

    # Join two independent records. A dismissal alone can never satisfy a PR.
    dismissed = set()
    for context, item in latest_by_context.items():
        match = re.fullmatch(r"code-review/dismissal/pr-([1-9][0-9]*)/review-([1-9][0-9]*)", context)
        if match and item["state"] == "success" and repo_url:
            number, review_id = match.groups()
            url = f"{repo_url}/pull/{number}#pullrequestreview-{review_id}"
            if item.get("target_url") == url and (item.get("creator") or {}).get("login") == "github-actions[bot]":
                dismissed.add((int(number), url))

    accepted_dismissals = {}
    approved_contexts: set[tuple[int, str]] = set()
    blocked_contexts: set[tuple[int, str]] = set()
    incomplete_contexts: set[tuple[int, str]] = set()
    error_contexts = {}
    for context, item in latest_by_context.items():
        match = SOURCE_CONTEXT_RE.fullmatch(context)
        if match is not None and item["state"] == "success":
            approved_contexts.add((int(match.group(1)), match.group(2).casefold()))
        elif match is not None and item["state"] == "error" and context.startswith("code-review/source/automated/"):
            key = (int(match.group(1)), match.group(2).casefold())
            blocked_contexts.add(key)
            error_contexts[key] = item.get("target_url") or ""
        elif (match is not None and item["state"] == "failure"
              and context.startswith("code-review/source/automated/")):
            key = (int(match.group(1)), match.group(2).casefold())
            url = item.get("target_url")
            description = item.get("description") or ""
            counts = completed_counts(key[0], description)
            if (key in open_contexts and (key[0], url) in dismissed
                    and counts and counts.groups() != ("0", "0")
                    and ((item.get("creator") or {}).get("login") == "github-actions[bot]"
                         or item["id"] in receipt_ids)):
                accepted_dismissals[key] = url
                continue
            blocked_contexts.add(key)
            if isinstance(description, str) and description.startswith("Review did not converge after "):
                incomplete_contexts.add(key)

    # Preserve the authorized local PASS / skip override. Otherwise a completed
    # automated review with P0/P1 or incomplete coverage blocks instead of pending.
    accepted_dismissals = {key: url for key, url in accepted_dismissals.items() if key not in approved_contexts}
    approved_contexts.update(accepted_dismissals)
    blocked = sorted((open_contexts - approved_contexts) & blocked_contexts)
    if blocked:
        number, base_sha = blocked[0]
        if (number, base_sha) in error_contexts:
            return Resolution("error", f"Cloud review failed for PR #{number} at {base_sha[:12]}. Retry /review.",
                              error_contexts[(number, base_sha)])
        if (number, base_sha) in incomplete_contexts:
            return Resolution(
                "failure", f"Review did not converge for PR #{number} at {base_sha[:12]}.",
            )
        return Resolution(
            "failure", f"Review completed with P0/P1 for PR #{number} at {base_sha[:12]}.",
        )

    # Another submitted AI review of this same head may still request changes.
    for key, url in sorted(accepted_dismissals.items()):
        number = key[0]
        if reviews_for_pr is None:
            raise ResolutionError("dismissal requires current GitHub review states")
        matching_dismissal = False
        review_authors = ("github-actions[bot]", os.getenv("DORIS_REVIEW_APP_BOT", ""))
        for review in reviews_for_pr(number):
            if (review["commit_id"] != head_sha or review["user"]["login"] not in review_authors
                    or "<!-- code-review-completion:" not in (review.get("body") or "")):
                continue
            review_url = f"{repo_url}/pull/{number}#pullrequestreview-{int(review['id'])}"
            if review["state"] == "CHANGES_REQUESTED":
                return Resolution("failure", f"An active AI review still requests changes for PR #{number}.", review_url)
            if review_url == url and review["state"] == "DISMISSED":
                matching_dismissal = True
        if not matching_dismissal:
            return Resolution("failure", f"Could not verify the dismissed AI review for PR #{number}.", url)

    missing = sorted(open_contexts - approved_contexts)
    if missing:
        number, base_sha = missing[0]
        remaining = len(missing) - 1
        suffix = f" (+{remaining} more)" if remaining else ""
        return Resolution(
            "pending",
            f"Awaiting code review for PR #{number} at {base_sha[:12]}{suffix}.",
        )

    if accepted_dismissals:
        key = min(accepted_dismissals)
        number, url = key[0], accepted_dismissals[key]
        return Resolution("success", f"Code review passed after manual review dismissal for PR #{number}.", url)

    count = len(open_contexts)
    noun = "context" if count == 1 else "contexts"
    return Resolution(
        "success",
        f"Code review passed for {count} open PR {noun} on {head_sha[:12]}.",
    )


def load_list(path: Path, name: str) -> list[object]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, list):
        raise ResolutionError(f"{name} JSON must be an array")
    return value


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pulls-file", type=Path, required=True)
    parser.add_argument("--statuses-file", type=Path, required=True)
    parser.add_argument("--head-sha", required=True)
    parser.add_argument("--repo-url", default="")
    parser.add_argument("--repository")
    parser.add_argument("--github-api-helper")
    args = parser.parse_args()

    resolution = resolve_status(
        load_list(args.pulls_file, "pulls"),
        load_list(args.statuses_file, "statuses"),
        head_sha=args.head_sha, repo_url=args.repo_url,
        reviews_for_pr=lambda number: list_reviews(args.github_api_helper, args.repository, number),
    )
    print(f"state={resolution.state}")
    print(f"description={resolution.description}")
    print(f"target_url={resolution.target_url}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
