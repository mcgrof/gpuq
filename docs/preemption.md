<!-- SPDX-License-Identifier: MIT -->
# Priorities and preemption

There are three priority tiers: `high` for short interactive jobs, `normal`
(the default), and `low` for background work.

A low-priority job uses a resource only while no normal job is waiting.
When a normal job reaches the head of the queue, the low job is asked to
checkpoint and exit; it then goes back to the queue under the same run ID
and run directory, and resumes when the resource is free again.

```sh
gpuq submit --experiment sweep --priority low --expected-minutes 240 \
  --preempt-grace-minutes 15 -- /path/to/env/bin/python train.py
gpuq preempt RUN_ID          # ask your own run (or anyone's low run) to yield now
gpuq preempt --stop RUN_ID   # yours only: checkpoint and end as cancelled
```

## High priority

A high-priority job is for a person waiting at the prompt: a quick
evaluation, a smoke test, a profile. It should start within about a
minute even when a long job holds the GPU.

```sh
gpuq submit --experiment probe --priority high --expected-minutes 3 \
  -- /path/to/env/bin/python eval_one_batch.py
```

- It claims before every queued normal and low job, FIFO among high jobs.
- If another run holds the resource when the high job reaches the head of
  the queue, the high job's worker asks that run to yield, whoever owns
  it, normal or low. The run gets the usual notice (signal and
  `$GPUQ_PREEMPT_FILE`), but only `min(its own grace,
  high_preempt_grace_seconds)` to checkpoint: 60 seconds by default
  instead of 15 minutes. It is then **requeued, never cancelled**, and
  restarts after the high job (see below).
- A running high job is never preempted by the queue; the next high job
  waits for it. Tandem members are not preempted either, because
  requeueing one member alone would break its group's start barrier; the
  high job waits for them as for any other run.

### Limits

Because a high job jumps the queue and interrupts other users' work, the
tier is only for short jobs, and the queue enforces that:

| Config key | Default | Meaning |
| --- | --- | --- |
| `high_max_minutes` | 5 | `--expected-minutes` above this is refused, and the run gets a [timeout](limits.md) of this length (or the shorter `--timeout-minutes` given). Overrunning it fails the run with `service_result` `timeout`. |
| `high_preempt_grace_seconds` | 60 | Most time a preempted run gets to checkpoint while a high job waits. |
| `high_per_hour` | 6 | High submissions per user in any 60 minutes. |

Each user may also have only one unfinished high job at a time. The
worker re-applies the timeout cap from the deployment's configuration
when it starts a high run, so a row written by an older client or edited
by hand cannot hold the GPU for hours. The timeout keeps applying to a
high run even after a preemption notice.

### The restart guarantee

A run that a high job preempts loses neither its place nor its run:

1. It stays `running` and keeps the device until systemd has drained its
   process tree, as with any preemption.
2. The finalizer returns it to `queued` under the same run ID, run
   directory and sequence number, and launches a fresh unit
   (`gpuq-RUN_ID-rN.service`). A transient `systemd-run` failure is
   retried. Only if the new unit provably cannot be created does the run
   end as `failed` with `service_result` `requeue-launch-failed`, recorded
   in its events, never silently.
3. Its sequence number puts it at the front of its tier: it claims as
   soon as the high jobs ahead of it are done, before every job of its
   tier that was waiting behind it or arrived later.
4. If the finalizer itself was interrupted (a reboot, for example),
   `gpuq reconcile RUN_ID` requeues a run with a pending preemption
   instead of marking it failed.

What the run keeps is what it saved. A payload that checkpoints under
`$GPUQ_RUN_DIR/checkpoints/` on the notice (or periodically) resumes from
there. **A payload that does not checkpoint restarts from scratch**: it
is the same command started again, with `GPUQ_ATTEMPT` incremented. An
exit status of 0 after the notice means the work finished, so the run
completes. Only the owner's own `gpuq cancel` or `gpuq preempt --stop`
ends a preempted run without a restart. A preemption request is not
withdrawn if the high job that made it is cancelled: the run still
yields and is requeued.

### Why preemption rather than sharing the GPU

The alternative is to co-schedule: start the high job next to the current
run when the device has enough free memory for a declared need, such as a
`--gpu-mem-gb`. It avoids interrupting anyone and needs no checkpoint,
but it does not fit this queue:

- The device guard would have to accept another job's processes on the
  device, and the one-active-run-per-resource invariant would become a
  per-slot one, so the queue would no longer be a plain reservation.
- Memory is shared without isolation. A run whose memory grows later (or a
  high job that underestimates its need) can push the other one out of
  memory. That loses the long run's work, the opposite of the guarantee
  above. Per-process memory accounting is also vendor-specific (NVIDIA
  and AMD report it differently), while gpuq's guard and telemetry are
  vendor-neutral.
- The high job would get a share of the compute, not all of it, and frameworks
  that preallocate most device memory (vLLM, JAX) would make co-scheduling
  impossible exactly when long jobs run.

Preemption reuses the existing notice, grace and requeue machinery, keeps
exactly one run on the device, and its cost is bounded and visible: the
preempted run loses at most the work since its last checkpoint plus up
to a minute of waiting, and the high job waits up to
`high_preempt_grace_seconds` plus the poll interval.

## Ordering

Queued jobs claim in the order (high, then normal, then low; then
submission sequence). A requeued job keeps its sequence number, so it
resumes at the front of its tier, ahead of jobs of its priority submitted
after it. The queue preempts a normal run only for a high job; otherwise
only their owner can ask normal jobs to yield.

## The protocol

1. The worker of the normal job at the queue head sets `preempt_requested`
   on the running low job and records an event. Workers run as their own
   users, so nobody signals another user's processes: the low job's own
   worker sees the request at its next poll.
2. That worker writes `$GPUQ_PREEMPT_FILE` (`preempt.json` in the run
   directory: request time, grace, mode) and sends `--preempt-signal`
   (default `SIGUSR1`, or `none`) to the payload's main process only.
3. The payload saves its state under `$GPUQ_RUN_DIR/checkpoints/` at its
   next safe point and exits with a nonzero status (75, `EX_TEMPFAIL`, is
   conventional). An exit status of 0 means the work finished: the run
   completes and is not requeued.
4. If the payload is still running when the grace period ends, the worker
   terminates it as in a cancellation. It is still requeued and restarts
   from its last periodic checkpoint.
5. The finalizer runs after systemd has drained the unit's process tree,
   as for any other job. Only then does it return the row to `queued`,
   which releases the slot, and launch a new unit named
   `gpuq-RUN_ID-rN.service`. Logs append to the same files.

The payload sees `GPUQ_PRIORITY`, `GPUQ_PREEMPT_FILE`,
`GPUQ_PREEMPT_SIGNAL` and `GPUQ_ATTEMPT` (1 on the first start). It should
remove nothing in `checkpoints/` on start; it resumes from what it finds.

## Shell wrappers

The signal goes to the payload's main process only, so that helper
processes such as data loaders or inference engines do not receive a
signal they do not handle. A shell script as the main process must either
`exec` its program, trap the signal and forward it, or ignore it
(`trap '' USR1`) and let the program poll `$GPUQ_PREEMPT_FILE`. An
untrapped `SIGUSR1` terminates bash, and its program would then be killed
by the unit's cleanup before it could checkpoint.

## Upgrading

The new columns (`priority`, `preempt_requested`, `preempt_signal`,
`preempt_grace_seconds`, `requeues`, and for high priority
`yield_grace_seconds`) are added to an existing database on first use.
Older clients still read and write the wider table, but they ignore
priorities they do not know: an older worker treats a high job as a
normal one when it decides whether it heads the queue, and honors a
high job's preemption request with its own (longer) grace period. Upgrade
every client on a host together, ideally while nothing is queued; see
[operations](operations.md#upgrade-a-live-queue).
