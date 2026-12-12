# Release review

The candidate is a local prototype with a verified AWS sandbox recovery
drill. The AWS comparison matrix and live-model evaluation remain open. Keep
drafts and detailed execution evidence local.

1. In a clean checkout, install the locked environment with
   `uv sync --locked --python 3.12`. Run `make lint test demo-local`.
2. Run `scripts/test-emulator` for emulated AWS coverage when Docker and the
   checksum-pinned package are available. Confirm that the test Compose project
   was removed. Use only a project you own for manual cleanup.
3. Run the [recovery evaluator](../experiments/README.md) and its verifier.
   Compare the results with the [public evidence](../experiments/evidence/local-recovery.json).
4. Audit the locked Python dependencies against current advisory data and scan
   the proposed release tree and Git history for secrets. Review the actual
   outputs, and record any unresolved findings or skipped checks before release.
5. Review the README, prototype limitations, release notes, and announcement
   drafts. Stage the curated evidence only. Keep raw logs, local plans,
   credentials, and Terraform state outside the release.
6. After approval, tag the reviewed commit and create a GitHub release marked as
   a pre-release. Use “AgentInfra · Local prototype” in the release title. Review
   attached files before publishing the release or announcements.
