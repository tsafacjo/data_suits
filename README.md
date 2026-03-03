"""
schedule_trigger.py
====================
Reads one or two config files (param + env), builds a Composite schedule tree
for each, and triggers AWS Step Function executions for every job that should
run today.

Patterns used
-------------
- Composite   : ScheduleTree > FrequencyNode > ScheduledJob
- Strategy    : RUN_STRATEGIES / LASTDATE_STRATEGIES dicts (no if/elif chains)
- Factory     : ScheduleFactory / EnvScheduleFactory
- Inheritance : Env* classes extend base classes, overriding only what changes
"""

import json
import logging
import uuid
from abc import ABC, abstractmethod
from datetime import date, timedelta
from typing import Callable

import boto3
from botocore.exceptions import BotoCoreError, ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Run strategies  (replaces if/elif chains in should_run)
# ─────────────────────────────────────────────────────────────────────────────

RunStrategy = Callable[[date, dict], bool]

def _daily_strategy(today: date, config: dict) -> bool:
    return True

def _monthly_strategy(today: date, config: dict) -> bool:
    trigger_day = config.get("day_of_month", config.get("dail_of_month", 1))
    return today.day == trigger_day

def _weekly_strategy(today: date, config: dict) -> bool:
    return today.weekday() == config.get("day_of_week", 0)

RUN_STRATEGIES: dict[str, RunStrategy] = {
    "daily":   _daily_strategy,
    "monthly": _monthly_strategy,
    "weekly":  _weekly_strategy,
}


# ─────────────────────────────────────────────────────────────────────────────
# Last-date strategies  (replaces if/elif chains in _compute_lastdate)
# ─────────────────────────────────────────────────────────────────────────────

LastDateStrategy = Callable[[date, dict], date]

def _last_day_daily(today: date, config: dict) -> date:
    return today - timedelta(days=1)

def _last_day_monthly(today: date, config: dict) -> date:
    return today.replace(day=1) - timedelta(days=1)

def _last_day_weekly(today: date, config: dict) -> date:
    return today - timedelta(days=today.weekday() + 1)

LASTDATE_STRATEGIES: dict[str, LastDateStrategy] = {
    "daily":   _last_day_daily,
    "monthly": _last_day_monthly,
    "weekly":  _last_day_weekly,
}


# ─────────────────────────────────────────────────────────────────────────────
# Abstract Component
# ─────────────────────────────────────────────────────────────────────────────

class ScheduleComponent(ABC):
    def __init__(self, name: str):
        self.name = name

    @abstractmethod
    def resolve(self, context: dict) -> dict:
        pass

    def __repr__(self):
        return f"{self.__class__.__name__}(name={self.name!r})"


# ─────────────────────────────────────────────────────────────────────────────
# Leaf — ScheduledJob
# ─────────────────────────────────────────────────────────────────────────────

class ScheduledJob(ScheduleComponent):
    """
    One named job under a frequency (e.g. 'file1' under 'daily').
    - Job key name is used as file_name in the Step Function payload.
    - Query #tokens are resolved against the runtime context.
    - secret is forwarded when present in the config.
    """

    def __init__(self, name: str, config: dict, frequency: str):
        super().__init__(name)
        self.config    = config
        self.frequency = frequency

    def _substitute(self, query: str, params: dict) -> str:
        for key, val in params.items():
            query = query.replace(f"#{key}", str(val))
        return query

    def _compute_lastdate(self, context: dict) -> date:
        today    = context.get("today", date.today())
        strategy = LASTDATE_STRATEGIES.get(self.frequency, _last_day_daily)
        return strategy(today, self.config)

    def should_run(self, context: dict) -> bool:
        today    = context.get("today", date.today())
        strategy = RUN_STRATEGIES.get(self.frequency)
        if strategy is None:
            raise ValueError(f"No run strategy registered for frequency: '{self.frequency}'")
        return strategy(today, self.config)

    def resolve(self, context: dict) -> dict:
        lastdate = context.get("lastdate") or self._compute_lastdate(context)
        prod     = context.get("prod", "default")
        query    = self.config.get("Query", "")

        return {
            "file_name":      self.name,
            "job":            self.name,
            "frequency":      self.frequency,
            "resolved_query": self._substitute(query, {"prod": prod, "lastdate": lastdate}),
            "run_date":       str(lastdate),
            "secret":         self.config.get("secret"),
        }


# ─────────────────────────────────────────────────────────────────────────────
# Composite — FrequencyNode
# ─────────────────────────────────────────────────────────────────────────────

class FrequencyNode(ScheduleComponent):
    """Groups all ScheduledJobs under a single frequency label."""

    def __init__(self, name: str):
        super().__init__(name)
        self._jobs: list[ScheduledJob] = []

    def add(self, job: ScheduledJob):
        self._jobs.append(job)
        return self

    def resolve(self, context: dict) -> dict:
        return {job.name: job.resolve(context) for job in self._jobs}

    def __iter__(self):
        return iter(self._jobs)


# ─────────────────────────────────────────────────────────────────────────────
# Composite — ScheduleTree (root)
# ─────────────────────────────────────────────────────────────────────────────

class ScheduleTree(ScheduleComponent):
    """Root of the composite tree. Holds FrequencyNodes."""

    def __init__(self):
        super().__init__("root")
        self._frequencies: list[FrequencyNode] = []

    def add(self, node: FrequencyNode):
        self._frequencies.append(node)
        return self

    def resolve(self, context: dict) -> dict:
        return {freq.name: freq.resolve(context) for freq in self._frequencies}

    def runnable_jobs(self, context: dict) -> list[ScheduledJob]:
        """Return only the ScheduledJobs that should run today."""
        return [
            job
            for freq in self._frequencies
            for job in freq
            if job.should_run(context)
        ]


# ─────────────────────────────────────────────────────────────────────────────
# Factory — ScheduleFactory (param config)
# ─────────────────────────────────────────────────────────────────────────────

class ScheduleFactory:
    """
    Builds a ScheduleTree from the param config:
        {
            'daily':   { 'file1': { 'Query': '...', ... } },
            'monthly': { 'file':  { 'day_of_month': 1, 'Query': '...' } },
        }
    """

    @staticmethod
    def from_config(config: dict) -> ScheduleTree:
        tree = ScheduleTree()
        for frequency, jobs in config.items():
            node = FrequencyNode(name=frequency)
            for job_name, job_config in (jobs or {}).items():
                node.add(ScheduledJob(
                    name=job_name,
                    config=job_config or {},
                    frequency=frequency,
                ))
            tree.add(node)
        return tree


# ─────────────────────────────────────────────────────────────────────────────
# Step Function Trigger — base
# ─────────────────────────────────────────────────────────────────────────────

class StepFunctionTrigger:
    """
    Resolves all runnable jobs from a ScheduleTree and fires one
    Step Function execution per job. Errors are logged and skipped.
    """

    def __init__(self, state_machine_arn: str, region: str = "eu-west-1"):
        self.state_machine_arn = state_machine_arn
        self._client = boto3.client("stepfunctions", region_name=region)

    def _build_execution_name(self, resolved: dict) -> str:
        short_id = str(uuid.uuid4())[:8]
        return f"{resolved['frequency']}-{resolved['file_name']}-{resolved['run_date']}-{short_id}"

    def _build_payload(self, resolved: dict) -> dict:
        """Param-config payload: file_name + resolved query + optional secret."""
        payload = {
            "file_name": resolved["file_name"],
            "query":     resolved["resolved_query"],
        }
        if resolved.get("secret") is not None:
            payload["secret"] = resolved["secret"]
        return payload

    def trigger(self, tree: ScheduleTree, context: dict) -> list[dict]:
        results  = []
        runnable = tree.runnable_jobs(context)

        if not runnable:
            logger.info("No jobs to run today.")
            return results

        for job in runnable:
            resolved       = job.resolve(context)
            execution_name = self._build_execution_name(resolved)
            payload        = self._build_payload(resolved)

            try:
                response = self._client.start_execution(
                    stateMachineArn=self.state_machine_arn,
                    name=execution_name,
                    input=json.dumps(payload, default=str),
                )
                logger.info(
                    "Started execution '%s' → file_name='%s' [%s]  arn=%s",
                    execution_name, resolved["file_name"],
                    resolved["frequency"], response["executionArn"],
                )
                results.append({
                    "status":        "started",
                    "file_name":     resolved["file_name"],
                    "frequency":     resolved["frequency"],
                    "executionArn":  response["executionArn"],
                    "executionName": execution_name,
                    "payload":       payload,
                })

            except (BotoCoreError, ClientError) as exc:
                logger.error(
                    "Failed to start execution for file_name='%s' [%s]: %s",
                    resolved["file_name"], resolved["frequency"], exc,
                )
                results.append({
