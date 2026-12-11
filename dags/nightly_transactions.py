"""Nightly transactions pipeline.

    resolve_run_date -> check_input -> submit_spark_application -> wait_for_spark_application -> verify_output
                                                                              (on any failure) -> stop_spark_application

Airflow only orchestrates. The data never passes through it: the tasks ask S3
whether a file exists, create a SparkApplication object, poll its status and
compare a few numbers. Only small strings (the run date, the application
name) travel between tasks through XCom.

Two DAGs are built from the same code:
  nightly_transactions                every day at 02:00, must finish by 06:00
  nightly_transactions_timeout_drill  manual only, with a 30 second wait limit
"""

from __future__ import annotations

from datetime import datetime, timedelta

import pendulum
from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.sdk import DAG, Param, get_current_context, task

import pipeline_common as common

CFG = common.load_config()
NAMESPACE = CFG["namespace"]
TZ = pendulum.timezone(CFG["schedule"]["timezone"])
DEADLINE = timedelta(minutes=CFG["schedule"]["deadlineMinutes"])
RUN_DATE = "{{ ti.xcom_pull(task_ids='resolve_run_date') }}"
APP_NAME = "{{ ti.xcom_pull(task_ids='submit_spark_application') }}"


class SubmitSparkApplicationOperator(SparkKubernetesOperator):
    """Creates the SparkApplication and returns its name; does not wait for the job.

    The stock operator (provider 10.17.1) always submits and then follows the
    driver pod to the end. Following one pod breaks when the Spark operator
    replaces the driver during a retry, so here the wait is left to a sensor
    that reads the SparkApplication status instead.

    Everything else is inherited: rendering the YAML template, the random name
    suffix, waiting until the application leaves SUBMITTED, and reattaching to
    an existing driver if Airflow retries this task.
    """

    def execute(self, context):
        self.name = self.create_job_name()
        self._setup_spark_configuration(context)
        self.log.info("SparkApplication %s created in namespace %s", self.name, self.namespace)
        # Pushed by hand: this operator family switches the automatic XCom push off.
        context["ti"].xcom_push(key="return_value", value=self.name)  # small string -> XCom
        return self.name


def alert_task_failed(context):
    """Task-level alert: runs when a task has failed and has no retries left."""
    ti = context["ti"]
    common.send_alert(
        CFG,
        f"[pipeline] FAILED {ti.dag_id}.{ti.task_id}",
        f"Run: {context['run_id']}\nTask: {ti.task_id} (attempt {ti.try_number})\n"
        f"Error: {context.get('exception')}\nLogs: Airflow UI -> {ti.dag_id} -> {context['run_id']}",
    )


def alert_run_failed(context):
    """DAG-level alert: the run failed, or was stopped for missing its deadline."""
    run = context["dag_run"]
    common.send_alert(
        CFG,
        f"[pipeline] RUN FAILED OR LATE {run.dag_id}",
        f"Run: {run.run_id}\nReason: {context.get('reason')}\n"
        f"The run must finish within {DEADLINE} of its start (06:00 for the 02:00 schedule).",
    )


def build_dag(dag_id: str, schedule: str | None, wait_timeout: timedelta, description: str) -> DAG:
    with DAG(
        dag_id=dag_id,
        description=description,
        schedule=schedule,
        start_date=datetime(2026, 1, 1, tzinfo=TZ),  # explicit timezone: 02:00 local time, DST included
        catchup=False,
        max_active_runs=1,  # two runs must never write the same date folder at once
        dagrun_timeout=DEADLINE,  # a run still going at 06:00 is failed, which raises the "late" alert
        on_failure_callback=alert_run_failed,
        default_args={
            "owner": "data-platform",
            "retries": 0,
            "on_failure_callback": alert_task_failed,
        },
        params={
            "run_date": Param("", type="string", description="YYYY-MM-DD to process. Empty = the day before the run."),
        },
        user_defined_macros={"cfg": CFG},
        tags=["spark", "nightly"],
    ) as dag:

        @task(execution_timeout=timedelta(minutes=2))
        def resolve_run_date() -> str:
            """The day being processed: the trigger's run_date, or the day before the run."""
            context = get_current_context()
            requested = context["params"].get("run_date")
            if requested:
                return pendulum.parse(requested).to_date_string()
            run = context["dag_run"]
            started = pendulum.instance(run.logical_date or run.run_after).in_timezone(TZ)
            return started.subtract(days=1).to_date_string()

        @task(execution_timeout=timedelta(minutes=5), retries=3, retry_delay=timedelta(minutes=5))
        def check_input(run_date: str) -> None:
            """A missing file may just be late, so that case is retried; an empty file fails at once."""
            common.check_input(CFG, run_date)

        # Airflow-level retries cover the submit call itself (Kubernetes API
        # hiccup, operator webhook restarting). They do not rerun Spark work:
        # a job that fails after it started is retried by the Spark operator.
        submit = SubmitSparkApplicationOperator(
            task_id="submit_spark_application",
            namespace=NAMESPACE,
            application_file="spark/transactions-app.yaml",
            kubernetes_conn_id="kubernetes_default",
            startup_timeout_seconds=600,
            retries=2,
            retry_delay=timedelta(minutes=1),
            execution_timeout=timedelta(minutes=15),
        )

        # Turns green or red to match the SparkApplication: COMPLETED succeeds,
        # FAILED fails, anything else (SUBMITTED, RUNNING, a retry in progress) waits.
        wait = SparkKubernetesSensor(
            task_id="wait_for_spark_application",
            application_name=APP_NAME,
            namespace=NAMESPACE,
            kubernetes_conn_id="kubernetes_default",
            attach_log=True,
            poke_interval=30,
            mode="poke",
            timeout=wait_timeout.total_seconds(),
            execution_timeout=wait_timeout + timedelta(minutes=1),
        )

        @task(execution_timeout=timedelta(minutes=15))
        def verify_output(run_date: str) -> None:
            """Compares row count and total with the generator's expected numbers."""
            common.verify_output(CFG, run_date)

        @task(trigger_rule="one_failed", execution_timeout=timedelta(minutes=5), on_failure_callback=None)
        def stop_spark_application(app_name: str | None) -> None:
            """Runs only after a failure or timeout: removes an application that is still running.

            A finished application (COMPLETED or FAILED) is left in place so its
            driver log can be read until the time to live removes it.
            """
            from airflow.sdk.exceptions import AirflowFailException

            failed = AirflowFailException("An upstream task failed; see its log and the alert.")
            if not app_name or app_name == "None":
                raise failed  # nothing was submitted
            hook = KubernetesHook(conn_id="kubernetes_default")
            crd = dict(group="sparkoperator.k8s.io", version="v1beta2", plural="sparkapplications",
                       namespace=NAMESPACE, name=app_name)
            try:
                app = hook.custom_object_client.get_namespaced_custom_object(**crd)
            except Exception:
                raise failed from None  # already gone
            state = app.get("status", {}).get("applicationState", {}).get("state", "")
            if state in ("COMPLETED", "FAILED"):
                print(f"{app_name} already ended in state {state}; leaving it for the time to live")
            else:
                print(f"Deleting {app_name}, still in state {state or 'unknown'}")
                hook.custom_object_client.delete_namespaced_custom_object(**crd)
            # This is the last task of the DAG, so it has to end red for the run to be marked failed.
            raise failed

        run_date = resolve_run_date()
        checked = check_input(run_date)
        verified = verify_output(RUN_DATE)
        checked >> submit >> wait >> verified
        [submit, wait, verified] >> stop_spark_application(APP_NAME)

    return dag


# 02:00 start + 4 hours = 06:00. The Spark wait gets most of that budget.
build_dag(
    dag_id="nightly_transactions",
    schedule=CFG["schedule"]["cron"],
    wait_timeout=DEADLINE - timedelta(minutes=45),
    description="Clean, dedupe and total the previous day's transactions with Spark",
)

build_dag(
    dag_id="nightly_transactions_timeout_drill",
    schedule=None,
    wait_timeout=timedelta(seconds=30),
    description="Failure drill: same pipeline with a 30 second limit on the Spark wait",
)
