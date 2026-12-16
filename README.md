# Kronos for Agent PBX

Kronos stages one-time, recurring and ordered work for registered Agent PBX Callers and Operators. A managed Agent can address the Scheduler through `pbx_scheduler_request`. The local owner reviews the exact requester, targets, proposed actions and next occurrences before the daemon can dispatch a step.

This repository contains the Scheduler package and its ledger. The Agent PBX host adapter adds the MCP tools, lifecycle worker and owner review modal. Its feature flag defaults to off. The generic plugin author entry point reports package readiness.

## Request a schedule

Ask the Scheduler Agent directly in its pane or call `pbx_scheduler_request` from a managed Caller or Operator. The tool uses the current credential’s Agent and retained thread. Use a new UUID for a new request and reuse that UUID for retries of the same request.

```json
{
  "title": "Check the fixture after the next change",
  "timing": {"kind": "once", "after_seconds": 300},
  "steps": [
    {"target": "fixture-operator", "action": "operator_followup", "prompt": "Verify the fixture and report its result."},
    {"target": "fixture-caller", "prompt": "Read the fixture result and update the review."}
  ]
}
```

- **Once** takes a UTC epoch-second `start` or a relative `after_seconds`. The Scheduler resolves relative time when it records the proposal.
- **Interval** takes `interval_seconds` with a minimum granularity of one minute.
- **Cron** takes five numeric fields and an IANA `timezone`. Nonexistent local times are skipped. Repeated times choose the first instance by default. Set `fold` to `second` or `both` for the other behavior.
- **Bounds** include inclusive `start` and `end` and an optional occurrence `count`. The count includes manual runs and deliberate skips. A missed interval of downtime is coalesced to one recorded occurrence.
- **Missed time** defaults to `skip` beyond the configurable `grace_seconds` window. `catch_up_once` takes the latest missed slot and continues from there.
- **Steps** can send a prompt to a Caller or Operator, use an explicit Operator follow-up prompt, or reference an owner-reviewed workflow prompt. A workflow registry pins the target, project, role and prompt for each reference. Each step has a bounded `timeout_seconds`.

The local owner can approve once, until an expiry, until the end of an exact campaign, or until revoked. The grant covers one immutable revision and its exact steps. An edit replaces future work with a new proposal and requires another approval. Enable and disable preserve the current revision, and the owner can skip the next occurrence, run now, revoke the grant or cancel remaining work.

## Delivery and recovery

The daemon validates the grant and current target before submitting through the managed terminal delivery service. A command receipt records submission. The authorized recipient sends the terminal result with `pbx_scheduler_report`, naming the run and step. Each successful result releases the next step. A failed terminal result ends that occurrence. A later occurrence can still run subject to its grant and schedule.

A restart during dispatch or a timeout awaiting a terminal result creates a review hold. The current attempt and receipts remain in SQLite. The owner can reconcile the exact thread and close the uncertain occurrence from the Scheduler modal. An already submitted prompt may continue after revocation, and revocation prevents later sends.

The `/kronos show` review modal shows the grant, targets, timing preview and recent receipts. The distinct amber **KRONOS** banner and F8 expose pending approvals, missed windows, failed deliveries and uncertain outcomes. Execution remains available while the TUI is closed.

## Development

```sh
python -m pip install -e .
python -m pytest -q
```

Use a separate Agent PBX daemon home and dedicated tmux socket for host qualification. The plugin has no package dependencies beyond Python and its timezone data. Container, workspace and WorkerBee operations remain subject to the target Agent’s own execution policy.


A reviewed conditional check can attach typed fields and its exact workflow ID to
the terminal report. The 2.9 host joins that report to the admitted schedule
revision. The handoff uses a distinct Agent PBX DM grant and a durable receipt.
