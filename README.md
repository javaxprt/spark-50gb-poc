# Nightly Spark pipeline on a local Kubernetes cluster

A local copy of a nightly job that takes one large, unsorted CSV of
transactions from S3, cleans it, removes duplicates, totals the amount per
customer and writes Parquet back to S3. Everything runs inside a kind cluster
and is installed with Helm. MinIO stands in for S3. There is no Docker Compose.

> **Status (2026-12-10): built and verified end to end on the `laptop` profile.**
> `make up`, data generation, the DAG run, `make verify`, all six drills and the
> same-date rerun were run on this machine and passed. Results are in
> "Verification results" below. Two things were not run: the `full` profile and
> the build of MinIO from source (see "Not tested").

## Flow

```mermaid
flowchart LR
  subgraph airflow[namespace airflow]
    DAG["DAG nightly_transactions<br/>cron 0 2 * * *"]
    MP[Mailpit alert inbox]
  end
  subgraph op[namespace spark-operator]
    OP[Spark operator<br/>permanent pod]
  end
  subgraph jobs[namespace spark-jobs]
    APP[(SparkApplication)]
    DRV[Driver pod<br/>stable node]
    EX[Executor pods<br/>2 to 6, executor nodes]
  end
  subgraph storage[namespace storage]
    S3[(MinIO<br/>landing / curated)]
  end
  DAG -- "1 check input exists" --> S3
  DAG -- "2 create" --> APP
  OP -- watches --> APP
  OP -- "creates" --> DRV
  DRV -- "creates / removes" --> EX
  EX -- "read byte ranges, write Parquet parts" --> S3
  DAG -- "3 poll status every 30 s" --> APP
  DAG -- "4 compare counts" --> S3
  DAG -- "on failure or late" --> MP
```

1. At 02:00 the DAG checks that the day's file is in `s3://landing/transactions/dt=<date>/`.
2. It creates a `SparkApplication` object. Airflow does not run Spark.
3. The Spark operator sees the object and creates the driver pod. The driver
   cuts the file into 128 MB byte ranges and asks Kubernetes for executors.
4. Executors read their own ranges from S3, clean the rows, shuffle them to
   drop duplicates and to total per customer, and each writes its own Parquet
   part file to `s3://curated/customer_totals/dt=<date>/`.
5. Executors are removed. The driver pod stays `Completed` for its logs until
   the application's time to live (300 s locally) deletes both.
6. An Airflow sensor follows the application status, so the task turns green
   or red to match. A last task compares the output with expected numbers.

## Prerequisites

- Docker Desktop with at least 8 CPUs, 12 GB of memory and **15 GB of free
  space on Docker's virtual disk** (Settings, Resources). Check with
  `docker run --rm alpine df -h /`. A full disk makes Docker Desktop hang.
  Each copy of the 2 GB Spark image costs about 4 GB inside a kind node, so
  the image is loaded only on the three workers and only when its content changed.
- A MinIO server image. MinIO no longer publishes container images, so the
  chart's default cannot be pulled (see "MinIO image" below).
- `kubectl`, `helm`, `jq`, `python3`, `curl`, `openssl`, `make`.
- `kind` is downloaded into `./bin` by `make`; nothing is installed globally.
- `~/.kube/config` is not touched. The cluster's kubeconfig is `.kube/config`
  in this folder; use `export KUBECONFIG=$PWD/.kube/config` for your own `kubectl` calls.

## Run it

```bash
make up            # cluster, images, MinIO, Spark operator, Airflow, buckets (about 20 minutes the first time)
make gen-data      # write the messy CSV for yesterday (about 3.5 minutes for 2 GB)
make trigger       # run the DAG and wait; `make watch-pods` in a second terminal
make verify        # compare the Parquet output with the expected numbers
make down          # delete the cluster
```

Every target can be run again safely. `make help` lists them all.
`RUN_DATE=2026-12-08 make gen-data trigger verify` works on another day.

**Generate the data before Airflow's first scheduled run matters.** The DAG is
live as soon as Airflow starts, and Airflow immediately runs the most recent
02:00 slot (that is what `catchup=False` does: the latest slot, not the
backlog). With no input file that run retries `check_input` three times, five
minutes apart, then fails and sends an alert. That is the pipeline working as
designed, but do not trigger a manual run for the same date while it is active.

### Size profiles

| | `PROFILE=laptop` (default) | `PROFILE=full` |
|---|---|---|
| Input file | about 2 GB | about 50 GB |
| Executors | 1 core, 1 GB | 4 cores, 16 GB |
| Dynamic allocation | min 2, initial 2, max 6 | min 5, initial 5, max 20 |
| Shuffle partitions | 48 | 200 |
| File | `helm/values/profile-laptop.yaml` | `helm/values/profile-full.yaml` |

Only those values differ. Switch with `make install-pipeline PROFILE=full`
followed by `make gen-data PROFILE=full`; the DAG picks the new profile up
within about a minute (it reads a mounted ConfigMap).

**This machine uses `laptop`.** Docker has 16 CPUs and 15.6 GB of memory.
`full` needs at least 5 executors of 16 GB (20 at full scale-out, roughly 350 GB)
and about 120 GB of free Docker disk, so it cannot run here.

### User interfaces

| What | Command | Address |
|---|---|---|
| Airflow | `make ui-airflow` | http://localhost:8080, user `admin` |
| Spark UI (only while a job runs) | `make ui-spark` | http://localhost:4040 |
| MinIO console | `make ui-minio` | http://localhost:9001, user `pipeline` |
| Alerts (Mailpit) | `make ui-alerts` | http://localhost:8025 |

`make password` prints the two generated passwords.

## Pinned versions

| Component | Version | Why this one |
|---|---|---|
| kind | v0.33.0 | latest release |
| Kubernetes node image | v1.35.8 (by digest) | published for kind v0.33.0; one minor behind the newest (1.37) |
| Spark operator chart / app | 2.6.1 / 2.6.1 | latest; submits with its bundled Spark 4.2.1 |
| Spark | 4.2.1 (`apache/spark:4.2.1-scala2.13-java21-python3-ubuntu`) | same version the operator submits with, so the submitter and the image agree |
| hadoop-aws / AWS SDK bundle / analyticsaccelerator-s3 | 3.5.0 / 2.35.4 / 1.3.1 | Spark 4.2.1 bundles Hadoop 3.5.0; the other two are what hadoop-aws 3.5.0 is built against |
| spark-hadoop-cloud | 2.13-4.2.1 | enables the S3A committer for Spark 4.2.1 |
| Airflow chart / Airflow | 1.22.0 / 3.2.2 | latest chart and its default image |
| apache-airflow-providers-cncf-kubernetes | 10.17.1 | shipped in the Airflow 3.2.2 image; no custom Airflow image is built |
| MinIO chart / server | 5.4.0 / RELEASE.2025-09-07T16-13-09Z | latest community chart; the server image is local because MinIO withdrew its published images |
| Mailpit chart / app | 0.39.2 / v1.34.0 | latest |
| numpy / boto3 (generator only) | 2.2.6 / 1.43.0 | numpy 2.2 is the last line for the image's Python 3.10 |

The request suggested Spark 3.5.x "or whatever the operator chart supports".
Operator 2.6.1 runs `spark-submit` from its own Spark 4.2.1, so 4.2.1 was chosen.

## What each component does

- **Spark operator.** A permanent pod that watches `SparkApplication` objects
  in `spark-jobs` only. It runs `spark-submit` for each one, tracks its state,
  retries it according to `restartPolicy`, and deletes it after its time to live.
- **Driver.** One pod per application. It plans the query, cuts the file into
  chunks, hands tasks to executors and commits the output. No row data passes
  through it. It runs on the node labelled `pipeline/pool: stable`.
- **Executors.** Pods created and removed by the driver (dynamic allocation).
  They read from S3, clean, shuffle and write to S3. Shuffle tracking keeps an
  executor alive while another stage still needs its shuffle files, because
  Kubernetes has no external shuffle service.
- **Sensor.** `wait_for_spark_application` reads the application status every
  30 seconds: `COMPLETED` is green, `FAILED` is red, anything else waits.
- **XCom.** Carries two short strings between tasks: the run date and the
  application name. Data never goes through it.
- **Time to live.** `timeToLiveSeconds` on the application. After it, the
  operator deletes the application and Kubernetes removes the driver pod with it.

### Two kinds of retry

- **Spark level** (`restartPolicy: OnFailure`, 2 retries, 20 s apart): the
  operator resubmits the whole application when the driver is lost or the job
  fails. Losing an executor does not need this; the driver reruns only the lost tasks.
- **Airflow level** (`retries=2` on the submit task): covers the submit call
  itself, for example the Kubernetes API or the operator's webhook being
  briefly unavailable. It never reruns Spark work. The sensor has no retries,
  so the two do not multiply: a job gets at most 3 Spark attempts.

### Why reruns are safe

The output folder is decided by the run date alone and is written with
overwrite mode, so a retry or a second run replaces `dt=<date>` instead of
adding to it. `max_active_runs=1` stops two runs writing it at once. The S3A
"magic" committer makes part files visible only when the job commits, so a job
that dies half way leaves nothing behind.

## Design choices and assumptions

- **Submit and wait are separate tasks.** In provider 10.17.1 the
  `SparkKubernetesOperator` always submits and then follows the driver pod. That
  breaks when the operator replaces the driver during a retry. The DAG uses a
  ten-line subclass that stops after the submit and returns the application
  name, and `SparkKubernetesSensor` does the waiting.
- **LocalExecutor.** Every Airflow task is a light API call, so tasks run in
  the scheduler pod. No workers, Celery or Redis.
- **DAGs** reach Airflow through kind `extraMounts` (`./dags` on every node)
  and a hostPath volume. Edit a DAG file and Airflow sees it within 30 seconds.
- **The pipeline chart is installed twice by `make up`:** first for namespaces,
  secrets and RBAC (MinIO needs its Secret to exist), then again with the bucket
  job enabled once MinIO is running. Its release lives in `default` because it
  creates the four namespaces itself.
- **Secrets** are generated once into `.generated/secrets.yaml` (not in git)
  and become Kubernetes Secrets through the pipeline chart. DAG and Spark code
  read them from environment variables or an Airflow connection.
- **One currency.** Amounts are summed as they are; the generator only writes
  USD (in mixed case). Per-currency totals would need a different grouping.
- **Timezone** is `America/New_York` (`schedule.timezone` in the pipeline chart).
- **Lateness.** Airflow 3 has no SLA feature. The DAG has `dagrun_timeout` of
  4 hours: a run still going at 06:00 is failed and the DAG-level callback sends the alert.
- **A valid row** has a transaction id, a customer id, an amount above zero and
  a `yyyy-MM-dd HH:mm:ss` timestamp, after trimming. Everything else is dropped.
- **One uncompressed file.** Spark can split a plain CSV into byte ranges. A
  single gzip file cannot be split: one executor would read all 50 GB alone.

### MinIO image

`quay.io/minio/minio` now answers 401 and `docker.io/minio/minio` 404, so the
image named in the MinIO chart cannot be pulled. `make build-images` therefore
supplies a local image, `nightly-minio:RELEASE.2025-09-07T16-13-09Z`, and loads
it into the kind node:

1. If an official `quay.io/minio/minio:latest` of that release is already on
   the machine, it is tagged and used. This is what happened here.
2. Otherwise the same release is built from source with `images/minio/Dockerfile`.

MinIO's `mc` client image is gone too, so the bucket job uses `boto3` from the Spark image.

## Verification results

All of this was run on 2026-12-10 with `PROFILE=laptop` and `RUN_DATE=2026-12-09`.

**Pods after `make up`** (`kubectl get pods -A`, system pods left out):

```
airflow          airflow-api-server-5cdfd4b757-t9c4l          1/1  Running
airflow          airflow-create-user-97gfx                    0/1  Completed
airflow          airflow-dag-processor-69f8cf77d-hv5th        2/2  Running
airflow          airflow-postgresql-0                         1/1  Running
airflow          airflow-run-airflow-migrations-rmgh4         0/1  Completed
airflow          airflow-scheduler-0                          2/2  Running
airflow          mailpit-9db9c568-vzcs8                       1/1  Running
spark-operator   spark-operator-controller-c85b585bf-phx6l    1/1  Running
spark-operator   spark-operator-webhook-7f458b5869-q7xvd      1/1  Running
storage          bucket-setup-4qkdd                           0/1  Completed
storage          minio-74565c4bc5-fjckk                       1/1  Running
```

**Generated input** (`_expected.json`): 2,142,164,729 bytes, 33,046,910 rows,
of which 646,910 duplicates and 662,073 invalid; 31,751,000 distinct valid
transactions, 810,000 customers, total 79,404,073,566.13. Written in 202 s.

**DAG run** `manual__2026-12-09__20261211T021525`: green in 3 minutes, one Spark attempt.

```
21:15:41 driver  Running    nightly-spark-worker     (stable pool)
21:15:50 exec-1  Running    nightly-spark-worker3
21:15:50 exec-2  Running    nightly-spark-worker2
21:16:06 exec-3, exec-4, exec-5 Running
21:16:10 exec-6  Running    nightly-spark-worker2    (6 = maxExecutors)
21:17:47 executors Succeeded and removed
21:17:50 driver  Succeeded  (pod stays Completed), SparkApplication COMPLETED
```

**Job summary from the driver log:** rows read 33,046,910, valid 32,384,837,
after dedupe 31,751,000, customers written 810,000, total 79,404,073,566.13.

**Chunks.** The read stage had **16 tasks**. Expected: 2,142,164,729 bytes
divided by 128 MB = 15.96, so 16. Later stages: 12 tasks for the per-customer
shuffle (adaptive execution merged 48 partitions down to 12) and 6 write
tasks, one Parquet part file each. Confirmed from the Spark UI on port 4040
(`kubectl port-forward` to the driver, REST endpoint `/api/v1/applications/<id>/stages`)
during run `txn-20261209-9uc1rg2e`; the capture is in `.generated/spark-ui-stages.json`:

| Stage | Tasks | What it is |
|---|---|---|
| 0 | 16 | "any valid row?" guard, one short task per 128 MB chunk |
| 1 | 1 | result of the guard |
| 2 | 16 | the real read, clean and first half of dedupe: one task per chunk |
| 4 | 12 | dedupe and per-customer totals after the shuffle |
| 7 | 6 | Parquet write |

Stages 3, 5 and 6 show as skipped: Spark reuses shuffle output it already has.

**`make verify`:**

```
PASS  one row per customer (no duplicate customers): got 810000, expected 810000
PASS  customer count: got 810000, expected 810000
PASS  transactions after dedupe: got 31751000, expected 31751000
PASS  sum of amounts: got 79404073566.13, expected 79404073566.13
      output: s3://curated/customer_totals/dt=2026-12-09/ (6 part files), content sha256 bd9d480c...877e4
```

## QA record checks

`make qa RUN_DATE=2026-12-09` picks 10 records at random from the input CSV and
checks that each one arrived correctly in the Parquet output. It uses
[pytest](https://pytest.org) and [DuckDB](https://duckdb.org), both free and
open source, pinned in `qa/requirements.txt` and installed into `.venv/` on
first use.

The output has one row per customer, so a CSV record counts as correct when its
customer's row matches what the CSV says: every valid transaction counted once,
with the right total. The cleaning rules are written a second time in SQL in
`qa/conftest.py`, sharing no code with the Spark job, so a bug in the job
cannot hide by also being in the test. For each sampled record the test checks:

- **valid record:** the customer has exactly one output row, and its total and
  transaction count equal the values recomputed from the CSV;
- **invalid record** (empty customer, bad amount, bad date): it is left out of
  the customer's total, and no output row has an empty customer;
- **duplicated record:** it is counted once.

One extra test guards the test itself: the SQL rules must find the same number
of valid rows and distinct transactions as the generator recorded.

The seed is printed on every run. Repeat a run with `QA_SEED=<seed>`, or widen
it with `QA_SAMPLE_SIZE=300`. A JUnit report is written to
`.generated/qa-report.xml`. A run takes just under two minutes on the 2 GB
file, almost all of it loading the CSV. It needs the cluster up, reads MinIO
through a temporary port-forward on port 19000, and takes the keys from the
Kubernetes Secret. DuckDB downloads its `httpfs` extension on first use.

Result on 2026-12-11: 12 of 12 tests passed with 10 records, and 302 of 302
with 300 records (seed 7), which included invalid, duplicated and messy rows.
The failing path was not exercised: the output was never altered to see a test
go red.

## Failure drills

Each drill is a script in `scripts/` with its expected outcome in the header.

| Command | What it does | Expected outcome | Result on 2026-12-10 |
|---|---|---|---|
| `make drill-executor` | deletes one executor mid job | application stays `RUNNING`, 1 attempt, only lost tasks rerun, verify passes | **pass**: `Executor lost: 1` in the driver log, 1 attempt, verify OK |
| `make drill-driver` | deletes the driver mid job | operator resubmits after 20 s, run ends green, verify passes | **pass**: `FAILING`, `PENDING_RERUN`, `RUNNING`, `COMPLETED` after 2 attempts, verify OK |
| `make drill-bad-input` | uploads an empty and a corrupt file (dates 1999-01-01 and 1999-01-02) | empty: `check_input` fails, no Spark; corrupt: application `FAILED`, sensor red; alerts in Mailpit | **pass**: empty failed in the first task; corrupt `FAILED` after 3 attempts with "no valid rows"; 4 new alerts |
| `make drill-timeout` | runs the drill DAG with a 30 s wait limit | wait task fails within about a minute, running application is deleted, alert sent | **pass**: failed after 36 s, application removed, 2 alerts |
| `make drill-ttl` | watches a finished application | application and driver pod disappear 300 s after it ended | **pass**: removed about 5 min 8 s after the application ended, driver pod gone too |
| `make drill-rerun` | runs the same date twice | identical row count, total and content fingerprint | **pass**: both runs 810,000 rows, same total, same sha256 |

After every drill that ended with a successful run, the output fingerprint was
the same `bd9d480c...877e4` as the first clean run.

Two things to know:

- `make drill-timeout` kills a job that is writing the real date. Overwrite
  mode clears the date folder when a job starts, so that date has no output
  until the next successful run. Run `make trigger` afterwards.
- In a failed run the last task, `stop_spark_application`, is red on purpose:
  it is the DAG's final task and that is what marks the run failed.

## What would change on a real cloud cluster

- **Node scaling.** EKS with Karpenter or the cluster autoscaler adds nodes
  when executor pods are pending and removes them when they are idle.
- **Node pools.** Executors on spot nodes (losing one only reruns its tasks);
  the driver on an on-demand node, since losing it restarts the whole job. The
  `pipeline/pool` node selectors here become those two node groups.
- **S3 instead of MinIO.** Remove the endpoint, path-style and SSL settings and
  the static keys; use IAM roles for service accounts or EKS Pod Identity.
- **Shuffle storage.** Local NVMe or sized volumes for executors; 50 GB of
  input spills to disk.
- **Images** come from a registry (ECR) instead of `kind load`.
- **Airflow** would have a triggerer so the wait can be deferred, remote task
  logs, and Slack or PagerDuty instead of Mailpit.
- **Time to live** of a day or more, with driver logs shipped to a log store.

## Could not be done locally

- Real node autoscaling: kind has a fixed set of nodes.
- Spot interruptions: simulated only by deleting an executor pod.
- The `full` 50 GB profile: this machine has neither the memory nor the Docker disk.
- IAM-based S3 access and TLS to the object store.

## Not tested

- `PROFILE=full`. The values file exists and renders, but nothing was run with it.
- `images/minio/Dockerfile` (MinIO from source). This machine already had the
  official image, so the fallback build was never needed. On a clean machine it
  is the first thing to check if `make build-images` fails.
- A real 02:00 scheduled run on good data. The scheduled slot ran once during
  setup before the fixes; every later run was triggered by hand.
