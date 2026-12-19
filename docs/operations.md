<!-- SPDX-License-Identifier: MIT -->
# Operations

## Configure the host

Keep the configuration outside the public source tree. Supply it with
`--config` or `GPUQ_CONFIG`; there is no built-in config file location.
Set a deployment alias in `host`, plus explicit local `database` and
`artifact_root` paths. Actual OS hostnames are not automatically recorded.
Each alias must be unique among hosts sharing an archive destination.

The archive is disabled unless `archive_root` is configured. Enabling it
also requires an explicit `archive_mount`: use a mounted destination's
absolute mount point, or explicit `null` for an ordinary local directory.
Optionally set `archive_source` to verify the precise mounted source.

Optional keys limit the high-priority tier: `high_max_minutes` (5),
`high_preempt_grace_seconds` (60) and `high_per_hour` (6). See
[priorities](preemption.md#high-priority).

Choose the resource guard and device-selection environment from the
NVIDIA or AMD example. Verify device indices/UUIDs on the host. Different
resource names must refer to distinct devices; declaring the same GPU
twice creates independent reservations for one physical device.

For NVIDIA, select the same GPU with nvidia-smi --id,
CUDA_VISIBLE_DEVICES, telemetry_index, and optionally gpu_uuid.
For AMD, verify the render node and HIP device ordinal. The fuser guard
must see all relevant users' device file descriptors; the example uses
an administrator-approved passwordless invocation of that read-only tool.
If visibility fails, fix the guard rather than treating the device as idle.

The configuration file must not contain secrets. Job command arguments
and descriptions are visible to queue participants; use normal credential
files or your account's credential environment.

Initialize a dedicated state directory. Avoid pointing the database at
your home directory or another directory containing unrelated files:
initialization sets shared-directory permissions. Root, home and data
volumes need not have the same layout across hosts.

Lingering is necessary for unattended user services. After initial setup:

~~~sh
loginctl show-user "$USER" -p Linger
systemctl --user is-system-running
gpuq status
~~~

A degraded manager can mean an unrelated user unit failed; inspect the
specific gpuq service and journal when diagnosing a run.

## Update MOTD

Install the following optional system units, replacing the placeholder
executable, config and banner paths with private deployment locations.

The system's gpuq-motd.service:

~~~ini
[Unit]
Description=Refresh the GPU reservation login banner

[Service]
Type=oneshot
ExecStart=/path/to/installation/bin/gpuq --config /path/to/private/config.json motd --write /path/to/login-banner
~~~

The system's gpuq-motd.timer:

~~~ini
[Unit]
Description=Refresh the GPU reservation login banner periodically

[Timer]
OnBootSec=15s
OnUnitActiveSec=10s

[Install]
WantedBy=timers.target
~~~

Save them in the system unit directory selected by your administrator, then:

~~~sh
sudo systemctl daemon-reload
sudo systemctl enable --now gpuq-motd.timer
~~~

The static banner is a snapshot. The status command reads authoritative
current state. Avoid concurrent manual edits inside gpuq's managed MOTD
block. Unrelated administrator notices are preserved.

## Archive completed runs

Keep recent logs and telemetry on local SSDs for about 30 days. Use the
host's data filesystem or account home as appropriate; do not dump large
job output into root-backed temporary directories.

Preview and archive:

~~~sh
gpuq archive --older-than-days 30 --dry-run
gpuq archive --older-than-days 30 --prune-local
~~~

This handles only gpuq's dedicated artifact directories, not existing
repositories or unrelated logs. Pin needed comparisons.
Archive useful old checkpoints explicitly when active work no longer
needs them. Keep final/best evidence; moving to cold storage is not a
deletion policy.

An optional per-user timer can automate the log policy.

The user's gpuq-archive.service:

~~~ini
[Unit]
Description=Archive old completed experiment logs

[Service]
Type=oneshot
ExecStart=/path/to/installation/bin/gpuq --config /path/to/private/config.json archive --older-than-days 30 --prune-local
~~~

The user's gpuq-archive.timer:

~~~ini
[Unit]
Description=Daily completed-experiment archive check

[Timer]
OnCalendar=daily
Persistent=true
RandomizedDelaySec=15m

[Install]
WantedBy=timers.target
~~~

Save them in your systemd user unit directory. Review a dry run and archive
configuration before enabling the timer. Each user's timer archives only
that user's runs. Checkpoints are not included by this timer.

Keep a bounded system journal for operational logs according to your host
policy. Experiment stdout/stderr is independently saved in each run's
logs directory, so journal rotation is not the archival mechanism.

## Investigate a stalled reservation

~~~sh
gpuq show RUN_ID
systemctl --user status gpuq-RUN_ID.service
journalctl --user -u gpuq-RUN_ID.service
gpuq reconcile RUN_ID
~~~

A run that hangs while holding the device, for example a framework that
stays alive after a worker crashed, is caught by `--idle-minutes` if it was
submitted with one ([run limits](limits.md)). Reconciliation refuses active services and busy GPUs. Cancel your own job
through gpuq; never delete another user's row or kill a process just
because its estimate expired. A reboot does not automatically restart
experiments; resume from a saved checkpoint as a new run with --parent-run.

gpuq's worker units are transient, so a reboot also removes the workers
of queued runs. Each user then runs `gpuq relaunch`, which starts a new
worker for every one of their queued runs whose unit is gone, keeping its
place in the queue, and leaves live workers alone. `gpuq reconcile` on a
run that was being preempted requeues it rather than failing it.

## Upgrade a live queue

Upgrading gpuq does not stop running or queued jobs. Each job's unit runs
the interpreter and script path recorded when it was launched, so:

1. Install the new version into a **new** installation directory and
   point the shared `gpuq` command at it. Do not overwrite or remove the
   old directory while any unit launched from it is still alive
   (`systemctl --user list-units 'gpuq-*'` for each queue member): its
   workers, finalizers and requeued units keep using it.
2. The database schema migrates itself on first use by the new version:
   `ALTER TABLE ... ADD COLUMN` for any missing column, with defaults. It
   is additive; older clients keep working against the wider table. There
   is no manual migration step and no downgrade step.
3. Running jobs keep running under the old code until they finish. Old
   workers do not know newer priorities: they honor a high job's
   preemption request with their own grace period, and an old waiting
   worker treats a high job like a normal one when it checks whether it
   heads the queue. These effects end as the old jobs drain.
4. After the switch, each queue member runs `gpuq relaunch` (safe to
   repeat), then checks `gpuq status`. Every queued run should have a
   live worker: `systemctl --user is-active <unit>` for the unit
   `gpuq show RUN_ID` reports.

Configuration keys added by a release are optional; their defaults apply
until the operator sets them.

## Validate without using a GPU

Use an isolated local database and an additional CPU-test resource:

~~~json
{
  "guard_mode": "exit-zero-idle",
  "guard": ["/usr/bin/true"]
}
~~~

This custom guard is for CPU/control-path tests, not a GPU-idle check.
Test two user accounts submitting to the same resource, cancellation of
a sleeping process tree, and the archive destination independently.

The unit suite tests concurrent FIFO claims, owner checks, slot retention,
archive failures, checkpoint retention and streaming telemetry.
Actual GPU training/inference performance is not a queue benchmark.

## Desktop panels and status bars

`gpuq snapshot` prints a read-only, versioned JSON view intended for
frontends (GNOME Shell extensions, waybar, scripts). It never mutates the
queue, so a panel can poll it every few seconds, locally or over ssh:

~~~sh
gpuq snapshot                      # schema-versioned JSON
gpuq snapshot --format waybar      # {"text","tooltip","class","alt"}
ssh node-a 'GPUQ_CONFIG=/path/to/config.json gpuq snapshot'
~~~

Schema 1 contains `host`, `generated_at` and one entry per resource with
`active` (the running or needs-review run), the `queue` in claim order
(high, normal, low; each entry has `priority` and `preempt_requested`) with
`position`, estimated `expected_end` and `remaining_seconds`, and
`telemetry`: the latest device-wide gputop sample, with `age_seconds`
and a `stale` flag. Fields may be added within a schema version;
renaming or removing one increments `schema`.

While a run collects telemetry, each sample is also written to
`live/RESOURCE.json` beside the database, readable by the queue group.
Run directories stay private to their owners. The live file is
best-effort and is left behind when a run ends, hence the stale flag.

## Web view

`gpuq web` serves the same snapshot as a web page that refreshes itself
and as JSON, using only the standard library. It is read-only: nothing
on the page submits, cancels or edits a reservation. It listens on the
loopback address and port 8787 unless the configuration says otherwise:

~~~json
"web": {"bind": "0.0.0.0", "port": 8787, "refresh_seconds": 10}
~~~

~~~sh
gpuq web                     # http://127.0.0.1:8787/ by default
gpuq web --bind 0.0.0.0 --port 8080
curl -s http://HOST:8787/snapshot.json
~~~

Paths: `/` is the HTML page, `/snapshot.json` the schema-versioned view,
`/healthz` a liveness check. The server rebuilds the snapshot at most
once per second however many browsers poll it. The process needs the
same read access to the database and the `live/` directory as any queue
member, so run it as an account in the queue group; a sample system
unit with `DynamicUser` and `SupplementaryGroups` is in
`contrib/systemd/gpuq-web.service`. The page shows user names,
experiment names and descriptions, so bind beyond loopback only on a
trusted network, or put an authenticating reverse proxy in front.

A GNOME Shell extension lives in `contrib/gnome-shell-extension`.
A waybar module:

~~~json
"custom/gpuq": {
  "exec": "gpuq snapshot --format waybar",
  "return-type": "json",
  "interval": 10
}
~~~
