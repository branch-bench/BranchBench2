# Benchmark producer

The workflow [Run benchmarks](../../.github/workflows/run-benchmarks.yml) measures database systems on EC2 and puts the records in a private S3 bucket. The leaderboard repository imports the results on its own schedule. This directory holds the code of the workflow.

| File | Role |
| --- | --- |
| `producer.py` | Plans the run, starts the workers, waits, writes the completed markers, and terminates leftover workers. It runs on GitHub-hosted jobs. |
| `worker.sh` | EC2 user data. It prepares the VM, runs `measure.py` for one system, uploads the records, and powers off. |
| `measure.py` | Measures one system and writes the records. `producer.py` and `worker.sh` only call it. |

## What starts a run

| Event | Systems | Settings |
| --- | --- | --- |
| A pull request is merged into `main` | Each self-hosted system package in `dblib/systems/` that holds a changed file other than Markdown | Alpha, both lanes. The package's `benchmark.json` applies when the same merge adds or changes it. |
| A maintainer selects **Run workflow** on `main` | The system keys that the maintainer names | The inputs of the form |

These changes start no worker:

- A direct push to `main`. The plan job asks GitHub for the pull request whose merge commit is the pushed commit. Without one, nothing runs.
- A change to Markdown files only.
- A change outside `dblib/systems/<system>/`: shared engine code, the benchmark harness, tests, and this directory. See [Comparability](#comparability).
- A change to a hosted system, to a package without a connector, or to a self-hosted package without a `server` block in its `system.json`. The workers hold no service credential, and they start a server only as the container that block names.

The workflow always measures the commit that GitHub reports for the event (`github.sha`). It never checks out a pull request head or a ref from an input.

## Runs without the AWS variables

Every job after `plan` needs `BENCHMARK_ROLE_ARN` and `WORKER_INSTANCE_PROFILE`. While one of them is not set:

- The `plan` job still runs. It checks the request and logs the systems and settings.
- No other job runs. The workflow makes no AWS call and starts no worker.
- The run summary says that no EC2 worker launched. It links the manual procedure of the maintainers, which is in `DEPLOYMENT.md` of the private leaderboard repository.

Nothing else runs the plan. There is no automatic fallback to a Mac or to another host.

After both variables are set and the role works:

- A new eligible merge starts its workers automatically. It follows the jobs below, with the same rerun and cancellation rules.
- An earlier run that started no worker stays as it is. Nothing replays its plan. To measure those systems, a maintainer names them in **Run workflow**.

## Request file

A system package can hold `dblib/systems/<system>/benchmark.json`. Maintainers review it in the pull request.

| Field | Values | Default |
| --- | --- | --- |
| `phase` | `alpha`, `prod` | `alpha` |
| `lane` | `all`, `macro`, `micro` | `all` |
| `scales` | Microbench warehouse counts from 1, 2, 4, 8 | The phase default of `measure.py` |
| `hardware_profile` | A row name of the hardware table | The row with the name of the phase |

`{"phase": "prod", "lane": "macro"}` runs only the full Macrobench. `{"phase": "prod", "lane": "micro", "scales": [1, 2]}` runs only Microbench at W=1 and W=2.

The file applies only to the merge that adds or changes it. A later change to the package runs Alpha again. A request cannot set an instance type or a disk size. It names a row of the hardware table, and a maintainer adds a row in `producer.py` when a new machine is necessary.

A manual run has the same fields, and also `verbs`, `axes` and `macro_mode`. The plan job rejects an unknown value before any worker starts.

For Microbench, each scale needs at least one grid point. The points of an axis other than `scale` run only at W=1. The plan job uses the grid of the measured commit (`microbench/verbs/grid.py`) and applies two rules:

- A scale that the request names must have a point. `scales=1,2` with `axes=rows` is rejected, because W=2 has no `rows` point.
- When the request names no scale, the default scales without a point are left out. Prod with `axes=rows` runs W=1 only.

## Hardware table

| Row | Instance | Root disk | Data disk | Deadline of `measure.py` |
| --- | --- | --- | --- | --- |
| `alpha` | `t3a.xlarge` | 64 GiB gp3 | 64 GiB gp3 | 300 min |
| `prod` | `c8i.4xlarge` | 64 GiB gp3 | 500 GiB gp3 | 600 min |

Each worker is a fresh Ubuntu 24.04 x86_64 VM for one system. The data disk is XFS with reflink and holds only the database. `worker.sh` mounts it at the data directory that the connector of the system reports in `scope()["data_dir"]`, so a new system needs no change here. `measure.py` starts the system's server through `dblib.systems.lifecycle`: the container of its `server` block, with host networking and that data directory mounted, and before it the package's `install` script if it has one. The connector's data directory must be a plain path under `/home/ubuntu` and empty. The deadline follows the phase, not the row.

## Jobs

1. `plan` chooses the systems and settings. It has no AWS access. Its output `start_workers` is `true` when the plan holds a system and both AWS variables are set. The later jobs run only then.
2. `launch` starts one worker per system.
3. `observe-1` and `observe-2` wait until no worker is alive. A hosted job can run for 360 minutes and a prod worker can live for 645 minutes, so two jobs of at most 330 minutes each do the waiting. An observer repeats a failed EC2 query after one minute. It fails only when its last query failed.
4. `finish` writes one completed marker per complete upload. It also runs after a failure and after a cancellation. Its last step terminates the workers that still exist, in two cases only: the run was cancelled, or both observers ended normally.

Three independent paths stop a worker:

- The worker powers off when its script ends. A worker terminates when it powers off.
- A shutdown timer on the VM fires 45 minutes after the deadline of `measure.py`.
- The last step of `finish` terminates the workers by their `Stack` and owner tags.

A failed observer does not shorten the time of a worker. `finish` then terminates nothing, the workers continue, and the timer on each VM ends them. **Re-run failed jobs** repeats the observation and `finish` for the same workers.

## Complete and incomplete work

The marker of one system is all or nothing. `finish` publishes every record of an upload, or none.

| What happened | Exit code of `measure.py` | Result |
| --- | --- | --- |
| A workload failed, reached its own step deadline, or met an unsupported operation. The step deleted its database and stopped its server. | 0 | A recorded outcome. The record states it, and the marker publishes it. |
| A step could not prove that its database is gone, or its server did not stop. Later steps do not run. | 1 | Not complete. No marker. |
| The request reached the total deadline, so `timeout` interrupted it. `worker.json` then holds the exit code of `timeout`. | 124 or 137 | Not complete. No marker. |
| The VM stopped before the upload ended. | No `worker.json` | Not complete. No marker. |

An incomplete upload stays under `runs/` for inspection, and the importer never reads it. The finished steps of that upload are not published alone. **Re-run all jobs** measures the system again on a new worker.

## Time and EC2 budget

| | Alpha | Prod |
| --- | --- | --- |
| Step deadline, one Macrobench scenario | 30 min | 120 min |
| Step deadline, Microbench at one scale | 180 min | 180 min |
| Sum of the step deadlines of the default request | 360 min (1 scale, 6 scenarios) | 2160 min (4 scales, 2 campaigns of 6 scenarios) |
| Total deadline of `measure.py` | 300 min | 600 min |
| Longest life of one worker VM | 345 min | 645 min |
| Hosted observation | 660 min | 660 min |

One request costs at most one VM per system for the longest life above: a `t3a.xlarge` with 128 GiB of gp3 for Alpha, or a `c8i.4xlarge` with 564 GiB of gp3 for Prod. **Re-run all jobs** adds one VM for each system without a marker.

The step deadlines can add up to more than the total deadline. A request that reaches the total deadline is interrupted and publishes nothing. Split such a request by `lane` or `scales`, so that each part fits.

## Microbench smoke run

`measure.py --phase alpha --lane micro --smoke` checks that a system runs every branch operation once. It is opt-in. The workflow has no input for it and no phase selects it, so only a caller that passes the flag gets it.

| | Smoke run | Alpha default | Prod default |
| --- | --- | --- | --- |
| Data size | W=1 | W=1 | W=1, 2, 4, 8 |
| Conditions | The scale point of each verb, 8 points | The scale point of each verb, 8 points | Every axis at W=1, the scale axes at W=2, 4, 8 |
| Timed calls per point | 1 | 10 | 10 |
| Warm-up calls per point | 0 | 3 | 3 |
| Rows per change (`rows`, `written`, `upstream`, `distance`) | 1 | 100 | 100 |
| Rows per history commit | 1 | 10 | 10 |
| Follow-up rows after a branch or a commit | 1 | 1000 | 1000 |
| Probes of the control point | 1 | 3 | 3 |
| Agent workflows | None | Mini preset, simulation | Full preset, both modes |

The data load is the same in all three: the whole CH-benCHmark warehouse at the data size. The step deadline is also the same, 180 minutes.

The smoke record is a `verbs-1` record with the fields of every verbs record. It reports its own sampling and state:

- `reps` is 1, `warmup` is 0, `axes` is `["scale"]`, and `base` holds one row for each row count. The record does not report the 100-row base.
- `stats.points` holds `control` first and then one point per verb. Each verb point reports one timed call: its latency, or the status `unsupported`, `failed` or `crashed`.
- The control point is not a verb call. It writes the follow-up row on a fresh branch and reads the storage. It has no latency.
- The preparation is not timed. `stats.setup` reports the data load, and `prep_sec` of each point reports the untimed writes of that point.

`--smoke` fixes the workload. `measure.py` refuses it with `--scales`, `--axes`, `--verbs` or `--macro-mode`, with phase `prod`, and with a lane other than `micro`.

## Bucket layout

```text
runs/<run-id>/<attempt>/<system>/<system>/{macro,verbs}/<day>/<record>.json   records, written by the worker
runs/<run-id>/<attempt>/<system>/worker.json                                 exit code of measure.py, written after the last record
runs/<run-id>/<attempt>/<system>/worker.log                                  log of the worker
completed/<run-id>/<attempt>/<system>.json                                   marker, written last by finish
```

`<run-id>` is `github.run_id`. `<attempt>` is the attempt of the `launch` job. The marker holds `phase`, `system`, `meta` (the `system.json` of the measured commit), `engine_sha` and `files`.

`finish` writes a marker only when all of these are true:

- `worker.json` exists, so the worker uploaded every record.
- `measure.py` ended with exit code 0.
- At least one record exists, and every object name is a record name of this system.

Without a marker the importer ignores the upload. Every object is created with `If-None-Match: *`, and the bucket policy rejects a put without that header. No step can therefore replace an existing object.

## Reruns

| Action | Effect |
| --- | --- |
| **Re-run failed jobs** | Repeats the failed jobs and the jobs after them for the workers of the earlier launch. Use it after a failed observer or a failed `finish`. It starts no worker. |
| **Re-run all jobs** | Starts a new worker for each system without a marker in this run. A system that an earlier attempt completed is skipped. Use it when a measurement failed. |
| A new **Run workflow** | An independent measurement with a new run ID. |

One run ID therefore has at most one marker per system.

## Comparability

The `suite` field of each record (`macro-1`, `verbs-1`, set in `measure.py`) is the benchmark contract. The leaderboard never compares records of different suites.

- A change to one system package does not change the suite. The workflow measures that system again, and the other systems keep their records.
- A change to shared engine or harness code starts no worker. If the change alters what a measurement means, the same pull request must bump the suite. A maintainer then reruns the reference systems with **Run workflow**. Records of the old suite stay in the bucket and are not compared with the new ones.
- A shared change that does not alter the meaning of a measurement needs no rerun.

A smoke record has the suite `verbs-1` but a smaller state and one call per point. It is not comparable with a record of 10 timed calls. Its `reps`, `warmup` and `base` fields tell the two apart.

## Operator configuration

Set these Actions variables on the repository. The workflow uses no secret. Without `BENCHMARK_ROLE_ARN` or `WORKER_INSTANCE_PROFILE` a run plans and starts no worker: see [Runs without the AWS variables](#runs-without-the-aws-variables).

| Variable | Value |
| --- | --- |
| `RESULTS_BUCKET` | Name of the private results bucket. The leaderboard repository reads the same bucket. |
| `BENCHMARK_ROLE_ARN` | ARN of the IAM role that the hosted jobs assume through GitHub OIDC. |
| `WORKER_INSTANCE_PROFILE` | Name of the instance profile of the workers. |
| `DAPLAB_PROJECT` | Value of the DAPLab tag `project`. |
| `DAPLAB_OWNER` | Value of the DAPLab tag `billing-tag1`. |

The region is `us-east-1`. The workers use the default VPC and its default security group. The workflow creates no key pair and adds no inbound rule.

**OIDC role.** Trust the provider `token.actions.githubusercontent.com` with audience `sts.amazonaws.com` and this exact subject:

```text
repo:branch-bench@346003157/BranchBench2@1071067635:ref:refs/heads/main
```

Set the maximum session duration to 6 hours, because each observe job holds one session. The role needs:

| Action | Resource and condition |
| --- | --- |
| `ec2:RunInstances`, `ec2:DescribeInstances` | All resources |
| `ec2:CreateTags` | Only when `ec2:CreateAction` is `RunInstances` |
| `ec2:TerminateInstances` | Instances whose `Stack` tag starts with `gh-` and whose `billing-tag1` tag is the owner |
| `ssm:GetParameter` | `/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id` |
| `iam:PassRole` | The worker role, passed to `ec2.amazonaws.com` |
| `s3:ListBucket` | The results bucket |
| `s3:GetObject` | `runs/*` |
| `s3:PutObject` | `completed/*` |

**Worker role.** Trust `ec2.amazonaws.com`. Allow `s3:PutObject` on `runs/*` and nothing else. The worker cannot write a marker.

**Bucket policy.** The bucket policy must deny `s3:PutObject` on `runs/*` and `completed/*` for a request without the `If-None-Match` header (condition key `s3:if-none-match`). The worker and `finish` send `If-None-Match: *` with every object, so S3 refuses a write to a key that exists. This policy is what keeps a worker from replacing a record of a published run, because the worker role can write every key under `runs/`. Keep it when you change the bucket.

Each worker, volume and network interface carries the tags `project`, `billing-tag1`, `Project=BranchBenchLeaderboard`, `Phase`, `Stack=gh-<run-id>-<attempt>`, `System` and `Name=<project>-<owner>-<purpose>`.

**Repository.** Protect `main` so that a change needs a reviewed pull request. The workflow refuses a direct push, but only branch protection enforces the review.

## Tests

```bash
uv run --frozen python -m pytest tests/test_ci_producer.py tests/test_ci_measure.py
```

The producer tests replace the AWS CLI with an in-memory fake. They make no AWS call. The `measure.py` tests run the engine on an in-memory fake backend. They start no database server.
