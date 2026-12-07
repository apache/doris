#!/usr/bin/env python3

import unittest
from unittest.mock import patch

from resolve_code_review_status import ResolutionError, resolve_status


HEAD_SHA = "a" * 40
OTHER_HEAD_SHA = "d" * 40
BASE_SHA = "b" * 40
OTHER_BASE_SHA = "c" * 40


def pull(number: int, *, head: str = HEAD_SHA, base: str = BASE_SHA, state: str = "open") -> dict:
    return {
        "number": number,
        "state": state,
        "head": {"sha": head},
        "base": {"sha": base},
    }


def status(
    status_id: int,
    *,
    source: str = "local",
    pr_number: int = 123,
    base: str = BASE_SHA,
    state: str = "success",
) -> dict:
    return {
        "id": status_id,
        "state": state,
        "context": f"code-review/source/{source}/pr-{pr_number}/base-{base}",
    }


class ResolveCodeReviewStatusTest(unittest.TestCase):
    def test_accepts_one_matching_source(self) -> None:
        result = resolve_status([pull(123)], [status(1)], head_sha=HEAD_SHA)
        self.assertEqual("success", result.state)

    def test_requires_every_open_pr_with_the_same_head(self) -> None:
        pulls = [pull(123), pull(124, base=OTHER_BASE_SHA)]
        statuses = [status(1, pr_number=123)]
        result = resolve_status(pulls, statuses, head_sha=HEAD_SHA)
        self.assertEqual("pending", result.state)
        self.assertIn("PR #124", result.description)

    def test_accepts_different_sources_for_shared_head(self) -> None:
        pulls = [pull(123), pull(124, base=OTHER_BASE_SHA)]
        statuses = [
            status(1, pr_number=123),
            status(2, source="automated", pr_number=124, base=OTHER_BASE_SHA),
        ]
        result = resolve_status(pulls, statuses, head_sha=HEAD_SHA)
        self.assertEqual("success", result.state)
        self.assertIn("2 open PR contexts", result.description)

    def test_shared_head_recovers_after_another_pr_moves(self) -> None:
        statuses = [status(1, pr_number=123)]
        before = resolve_status(
            [pull(123), pull(124, base=OTHER_BASE_SHA)],
            statuses,
            head_sha=HEAD_SHA,
        )
        after = resolve_status(
            [pull(123), pull(124, head=OTHER_HEAD_SHA, base=OTHER_BASE_SHA)],
            statuses,
            head_sha=HEAD_SHA,
        )
        self.assertEqual("pending", before.state)
        self.assertEqual("success", after.state)

    def test_does_not_reuse_a_source_after_base_changes(self) -> None:
        result = resolve_status(
            [pull(123, base=OTHER_BASE_SHA)], [status(1)], head_sha=HEAD_SHA
        )
        self.assertEqual("pending", result.state)

    def test_ignores_closed_prs_and_prs_for_other_heads(self) -> None:
        pulls = [
            pull(123),
            pull(124, state="closed"),
            pull(125, head=OTHER_HEAD_SHA),
        ]
        result = resolve_status(pulls, [status(1)], head_sha=HEAD_SHA)
        self.assertEqual("success", result.state)

    def test_latest_state_wins_within_one_source_context(self) -> None:
        statuses = [status(1), status(2, state="pending")]
        result = resolve_status([pull(123)], statuses, head_sha=HEAD_SHA)
        self.assertEqual("pending", result.state)

    def test_another_success_source_can_satisfy_the_context(self) -> None:
        statuses = [
            status(1),
            status(2, state="pending"),
            status(3, source="skip"),
        ]
        result = resolve_status([pull(123)], statuses, head_sha=HEAD_SHA)
        self.assertEqual("success", result.state)

    def test_ignores_unscoped_legacy_code_review_success(self) -> None:
        statuses = [{"id": 1, "state": "success", "context": "code-review"}]
        result = resolve_status([pull(123)], statuses, head_sha=HEAD_SHA)
        self.assertEqual("pending", result.state)

    def test_returns_pending_without_an_open_pr(self) -> None:
        result = resolve_status([], [], head_sha=HEAD_SHA)
        self.assertEqual("pending", result.state)

    def test_completed_blocking_review_is_failure(self) -> None:
        result = resolve_status([pull(123)], [status(1, source="automated", state="failure")], head_sha=HEAD_SHA)
        self.assertEqual("failure", result.state)
        self.assertIn("P0/P1", result.description)

    def test_nonconverged_result_blocks_with_an_explicit_description(self) -> None:
        incomplete = dict(status(1, source="automated", state="failure"),
                          description="Review did not converge after 3 rounds for PR #123: P0=0, P1=0.")
        result = resolve_status([pull(123)], [incomplete], head_sha=HEAD_SHA)
        self.assertEqual("failure", result.state)
        self.assertIn("did not converge", result.description)
        self.assertNotIn("P0/P1", result.description)

    def test_description_does_not_decide_whether_review_passes(self) -> None:
        for state in ("success", "pending", "failure"):
            with self.subTest(state=state):
                source = dict(status(1, source="automated", state=state),
                              description="Review did not converge after 3 rounds")
                self.assertEqual(state, resolve_status([pull(123)], [source], head_sha=HEAD_SHA).state)

    def test_incomplete_result_can_be_replaced_or_explicitly_overridden(self) -> None:
        incomplete = dict(status(1, source="automated", state="failure"),
                          description="Review did not converge after 3 rounds")
        for source in ("automated", "local", "skip"):
            with self.subTest(source=source):
                result = resolve_status([pull(123)], [incomplete, status(2, source=source)], head_sha=HEAD_SHA)
                self.assertEqual("success", result.state)

    def test_incomplete_result_does_not_follow_other_heads_or_bases(self) -> None:
        incomplete = dict(status(1, source="automated", state="failure"),
                          description="Review did not converge after 3 rounds")
        for pulls in ([pull(124)], [pull(123, base=OTHER_BASE_SHA)], [pull(123, head=OTHER_HEAD_SHA)]):
            with self.subTest(pulls=pulls):
                self.assertEqual("pending", resolve_status(pulls, [incomplete], head_sha=HEAD_SHA).state)

    def test_local_or_skip_success_can_override_blocking_review(self) -> None:
        for source in ("local", "skip"):
            with self.subTest(source=source):
                result = resolve_status([pull(123)], [status(1, source="automated", state="failure"),
                    status(2, source=source)], head_sha=HEAD_SHA)
                self.assertEqual("success", result.state)

    def test_stale_blocking_result_is_not_reused(self) -> None:
        for pulls in ([pull(123, base=OTHER_BASE_SHA)], [pull(124)], [pull(123, head=OTHER_HEAD_SHA)]):
            with self.subTest(pulls=pulls):
                result = resolve_status(pulls, [status(1, source="automated", state="failure")], head_sha=HEAD_SHA)
                self.assertEqual("pending", result.state)

    def test_latest_automated_result_replaces_blocker(self) -> None:
        result = resolve_status([pull(123)], [status(1, source="automated", state="failure"),
            status(2, source="automated")], head_sha=HEAD_SHA)
        self.assertEqual("success", result.state)

    def test_shared_head_blocker_takes_precedence_over_pending(self) -> None:
        result = resolve_status([pull(123), pull(124)], [status(1, source="automated", state="failure")], head_sha=HEAD_SHA)
        self.assertEqual("failure", result.state)

    @patch.dict("os.environ", DORIS_REVIEW_APP_BOT="cloud[bot]")
    def test_late_cloud_blocker_survives_poll_loss_and_reconciles_dismissal(self):
        repo = "https://github.com/apache/doris"
        url = repo + "/pull/123#pullrequestreview-89"
        actor = {"login": "cloud[bot]"}
        receipt = dict(id=4, state="failure", creator=actor, target_url=url,
                       context=f"code-review/cloud/27/pr-123/base-{BASE_SHA}",
                       description="Review completed for PR #123: P0=0, P1=1.")
        passed = status(3, source="automated")
        late_poll = dict(status(5, source="automated", state="pending"),
                         target_url=repo + "/actions/runs/27")
        dismissal = dict(id=6, state="success", creator={"login": "github-actions[bot]"},
                         target_url=url, context="code-review/dismissal/pr-123/review-89")
        review = dict(commit_id=HEAD_SHA, user=actor, body="<!-- code-review-completion:t -->",
                      id=89, state="DISMISSED")

        def resolve(*entries):
            return resolve_status([pull(123)], list(entries), head_sha=HEAD_SHA, repo_url=repo,
                                  reviews_for_pr=lambda number: [review]).state

        self.assertEqual("success", resolve(passed))
        self.assertEqual("failure", resolve(passed, receipt))
        self.assertEqual("failure", resolve(late_poll, receipt, passed))
        self.assertEqual("success", resolve(late_poll, receipt, passed, dismissal))
        self.assertEqual("success", resolve(receipt, status(7, source="automated"), dict(receipt, id=8)))
        self.assertEqual("success", resolve(receipt, status(7, source="skip")))
        clean = dict(receipt, state="success", description="Review completed for PR #123: P0=0, P1=0.")
        self.assertEqual("success", resolve(clean))
        self.assertEqual("pending", resolve(dict(clean, description=receipt["description"])))
        incomplete = dict(receipt, description="Review did not converge after 3 rounds for PR #123: P0=0, P1=0.")
        self.assertEqual("failure", resolve(incomplete, dismissal))
        self.assertEqual("failure", resolve(receipt, dict(dismissal, creator=actor)))
        for fields in (dict(creator={"login": "unrelated[bot]"}), dict(target_url=repo + "/pull/124"),
                       dict(context=receipt["context"].replace(BASE_SHA, OTHER_BASE_SHA))):
            self.assertEqual("success", resolve(passed, dict(receipt, **fields)))

    def test_rejects_malformed_api_data(self) -> None:
        with self.assertRaisesRegex(ResolutionError, "base SHA"):
            resolve_status([pull(123, base="short")], [], head_sha=HEAD_SHA)


    @patch.dict("os.environ", DORIS_REVIEW_APP_BOT="cloud[bot]")
    def test_outstanding_review_and_terminal_worker_failure(self):
        repo = "https://github.com/apache/doris"
        run1, run2 = (repo + "/actions/runs/" + n for n in ("10", "11"))
        def pending(n, url):
            return dict(status(n, source="automated", state="pending"),
                        creator={"login": "github-actions[bot]"}, target_url=url,
                        description="Waiting for the cloud review receipt.")
        def receipt(n, run, state, description, url):
            return dict(id=n, context=f"code-review/cloud/{run}/pr-123/base-{BASE_SHA}", state=state,
                        description=description, target_url=url, creator={"login": "cloud[bot]"})
        def resolve(*rows):
            return resolve_status([pull(123)], list(rows), head_sha=HEAD_SHA, repo_url=repo)
        req1, req2 = pending(1, run1), pending(2, run2)
        ok = receipt(3, 10, "success", "Review completed for PR #123: P0=0, P1=0.",
                     repo + "/pull/123#pullrequestreview-81")
        failure = receipt(4, 11, "error", "Cloud review failed before a verdict for PR #123.", run2)
        self.assertEqual("pending", resolve(req1, req2, ok).state)
        self.assertEqual("error", resolve(req1, req2, ok, failure).state)
        self.assertEqual(run2, resolve(req2, failure).target_url)
        for bad in (dict(failure, creator={"login": "other"}), dict(failure, target_url=run1)):
            self.assertEqual("pending", resolve(req2, bad).state)
        newer = dict(ok, id=5, context=failure["context"])
        for receipts in ((newer, failure), (failure, newer)):
            self.assertEqual("success", resolve(req1, req2, *receipts).state)

        # Replaying an older run must not reset the later distinct request,
        # whether its predecessor passed, failed, or still lacks a verdict.
        first_pass = dict(ok, id=2)
        second_pending = dict(req2, id=3)
        replay = dict(req1, id=4)
        first_blocker = dict(first_pass, state="failure", description="Review completed for PR #123: P0=0, P1=1.")
        for first in ([first_pass], [first_blocker], []):
            rows = [req1, *first, second_pending, replay, newer]
            for history in (rows, list(reversed(rows))):
                self.assertEqual("success", resolve(*history).state)
            self.assertEqual("pending", resolve(req1, *first, second_pending, replay).state)
            self.assertEqual("success", resolve(*rows, dict(replay, id=6)).state)
        self.assertEqual("failure", resolve(req1, second_pending, newer, dict(first_blocker, id=7)).state)
        self.assertEqual("error", resolve(req1, second_pending, failure, replay).state)
        self.assertEqual("pending", resolve(req1, req2, failure, pending(6, repo + "/actions/runs/12")).state)


    @patch.dict("os.environ", DORIS_REVIEW_APP_BOT="cloud[bot]")
    def test_pre_registration_history_and_new_async_request_on_same_snapshot(self):
        repo = "https://github.com/apache/doris"
        run_url = repo + "/actions/runs/"
        cloud_context = f"code-review/cloud/{{}}/pr-123/base-{BASE_SHA}"
        legacy = dict(status(1, source="automated", state="pending"), target_url=run_url + "10",
                      creator={"login": "github-actions[bot]"}, description="Automated review is running for PR #123.")
        blocker = dict(id=2, state="failure", context=cloud_context.format(10), creator={"login": "cloud[bot]"},
                       target_url=repo + "/pull/123#pullrequestreview-81",
                       description="Review completed for PR #123: P0=0, P1=1.")
        clean = dict(blocker, id=3, context=cloud_context.format(11), state="success",
                     description="Review completed for PR #123: P0=0, P1=0.",
                     target_url=repo + "/pull/123#pullrequestreview-82")
        error = dict(blocker, state="error", target_url=legacy["target_url"],
                     description="Cloud review failed before a verdict for PR #123.")

        def state(*rows):
            return resolve_status([pull(123)], list(rows), head_sha=HEAD_SHA, repo_url=repo).state

        # The old dispatcher submitted before polling. Run 11 can have a
        # verified verdict even when it never wrote a pending status.
        for previous in ([legacy], [legacy, blocker], [legacy, error]):
            self.assertEqual("success", state(*previous, clean))
            self.assertEqual("success", state(clean, *reversed(previous)))
        self.assertEqual("error", state(legacy, error))

        # Once a new request is explicitly registered, an old PASS cannot
        # satisfy it, while a late verified blocker still takes effect.
        current = dict(legacy, id=4, target_url=run_url + "12",
                       description="Waiting for the cloud review receipt.")
        self.assertEqual("pending", state(legacy, current, dict(clean, id=5)))
        self.assertEqual("failure", state(legacy, current, dict(blocker, id=5)))

        legacy_pass = dict(legacy, id=7, state="success")
        replayed_poll = dict(legacy, id=6)
        self.assertEqual("success", state(legacy, legacy_pass))
        self.assertEqual("pending", state(legacy, current, replayed_poll, legacy_pass))
        self.assertEqual("pending", state(legacy_pass, replayed_poll, current, legacy))
        verified = dict(clean, id=8, context=cloud_context.format(12))
        self.assertEqual("success", state(legacy, current, legacy_pass, verified))
        self.assertEqual("failure", state(legacy, current, dict(blocker, id=5), legacy_pass))
        for source in ("local", "skip"):
            self.assertEqual("success", state(current, legacy_pass, status(8, source=source)))


if __name__ == "__main__":
    unittest.main()
