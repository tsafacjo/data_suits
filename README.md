# data_suits

from typing import Callable

# ─── Run Strategies: one function per frequency ───────────────────────────────

RunStrategy = Callable[[date, dict], bool]

def _daily_strategy(today: date, config: dict) -> bool:
    return True

def _monthly_strategy(today: date, config: dict) -> bool:
    trigger_day = config.get("day_of_month", config.get("dail_of_month", 1))
    return today.day == trigger_day

def _weekly_strategy(today: date, config: dict) -> bool:
    return today.weekday() == config.get("day_of_week", 0)


# ─── Registry: frequency name → strategy ─────────────────────────────────────

RUN_STRATEGIES: dict[str, RunStrategy] = {
    "daily":   _daily_strategy,
    "monthly": _monthly_strategy,
    "weekly":  _weekly_strategy,
}


# ─── In ScheduledJob ─────────────────────────────────────────────────────────

def should_run(self, context: dict) -> bool:
    today    = context.get("today", date.today())
    strategy = RUN_STRATEGIES.get(self.frequency)
    if strategy is None:
        raise ValueError(f"No run strategy registered for frequency: '{self.frequency}'")
    return strategy(today, self.config)


Adding weekly or any new frequency is now just one new function + one dict entry — no touching existing code:
pythondef _quarterly_strategy(today: date, config: dict) -> bool:
    return today.month % 3 == 1 and today.day == config.get("day_of_month", 1)

RUN_STRATEGIES["quarterly"] = _quarterly_strategy
Same improvement applies to _compute_lastdate which has the exact same if/elif smell:
pythondef _last_day_daily(today: date, config: dict) -> date:
    return today - timedelta(days=1)

def _last_day_monthly(today: date, config: dict) -> date:
    return today.replace(day=1) - timedelta(days=1)

def _last_day_weekly(today: date, config: dict) -> date:
    return today - timedelta(days=today.weekday() + 1)


LASTDATE_STRATEGIES: dict[str, Callable[[date, dict], date]] = {
    "daily":   _last_day_daily,
    "monthly": _last_day_monthly,
    "weekly":  _last_day_weekly,
}


def _compute_lastdate(self, context: dict) -> date:
    today    = context.get("today", date.today())
    strategy = LASTDATE_STRATEGIES.get(self.frequency, _last_day_daily)
    return strategy(today, self.config)

Before vs After:
BeforeAfterAdd new frequencyEdit should_run + _compute_lastdateAdd 2 functions + 2 dict entriesTestabilityMust instantiate ScheduledJobTest each strategy function in isolationReadabilityLong if/elif chainEach rule is a named, self-contained functionsuppose that we have have second config file to handle withe following pattern  another config file  with different content : env 
could create another class that heritage from previous and handle this one 
{"env":{'daily':{"file":{"url":"value","fromat_date":"%Y-%M-%d", "secret":"lambda"}}}27 févr.Great idea — inheritance fits perfectly here. The env config has the same frequency/job tree structure but adds new fields (url, format_date, secret). So we can subclass ScheduledJob and ScheduleFactory only, reusing everything else.
Let me first clarify one thing:Q: How do the two config files relate to each other?
A: Run independently (two separate trees)Q: Which env fields should be forwarded to the Step Function payload? (Select all that apply)
A: secret, url, file27 févr.Perfect. So the env tree runs on its own, and its payload carries file_name, url, and secret. Here's the inheritance design:
ScheduledJob          →   EnvScheduledJob        (adds url, format_date, secret)
ScheduleFactory       →   EnvScheduleFactory     (parses the env: wrapper)
StepFunctionTrigger   →   EnvStepFunctionTrigger (overrides _build_payload only)
python# ─── Env Leaf: extends ScheduledJob with url / format_date / secret ───────────

class EnvScheduledJob(ScheduledJob):
    """
    Extends ScheduledJob for the env config file.
    Adds url, format_date, and secret on top of the base job resolution.

    Config shape:
        { "url": "...", "format_date": "%Y-%m-%d", "secret": "lambda" }
    """

    def resolve(self, context: dict) -> dict:
        # reuse everything from the parent (file_name, query, run_date, …)
        base = super().resolve(context)

        # format run_date according to the env-specific format_date pattern
        fmt      = self.config.get("format_date", "%Y-%m-%d")
        run_date = context.get("lastdate") or self._compute_lastdate(context)

        base.update({
            "url":         self.config.get("url"),
            "format_date": fmt,
            "run_date":    run_date.strftime(fmt),   # override with formatted date
            "secret":      self.config.get("secret"),
        })
        return base


# ─── Env Factory: unwraps the {"env": {...}} wrapper ─────────────────────────

class EnvScheduleFactory(ScheduleFactory):
    """
    Parses the env config file which wraps the frequency tree under an 'env' key:
        { "env": { "daily": { "file": { "url": ..., "secret": ... } } } }
    """

    @staticmethod
    def from_config(config: dict) -> ScheduleTree:
        # unwrap the top-level "env" key
        inner = config.get("env", config)

        tree = ScheduleTree()
        for frequency, jobs in inner.items():
            node = FrequencyNode(name=frequency)
            for job_name, job_config in (jobs or {}).items():
                node.add(EnvScheduledJob(
                    name=job_name,
                    config=job_config or {},
                    frequency=frequency,
                ))
            tree.add(node)
        return tree


# ─── Env Trigger: overrides payload to include url + secret ──────────────────

class EnvStepFunctionTrigger(StepFunctionTrigger):
    """
    Extends StepFunctionTrigger to forward env-specific fields
    (file_name, url, secret) in the Step Function input payload.
    """

    def _build_payload(self, resolved: dict) -> dict:
        payload = {
            "file_name": resolved["file_name"],
            "url":       resolved.get("url"),
        }
        if resolved.get("secret") is not None:
            payload["secret"] = resolved["secret"]
        return payload

Usage — two independent trees, each with its own trigger
pythonif __name__ == "__main__":

    # ── config 1: param file (query-based jobs) ───────────────────────────────
    param_config = {
        'daily': {
            'file1': {'Query': 'SELECT * FROM tabl_#prod where date=#lastdate'},
            'file2': {'Query': 'SELECT * FROM other_#prod where date=#lastdate'},
        },
        'monthly': {
            'file': {
                'day_of_month': 1,
                'Query':  'SELECT * FROM tabl_#prod where date=#lastdate',
                'secret': 'fixscr',
            }
        }
    }

    # ── config 2: env file (url-based jobs) ───────────────────────────────────
    env_config = {
        "env": {
            "daily": {
                "file": {
                    "url":         "https://api.example.com/data",
                    "format_date": "%Y-%m-%d",
                    "secret":      "lambda",
                }
            }
        }
    }

    STATE_MACHINE_ARN = "arn:aws:states:eu-west-1:123456789012:stateMachine:MyStateMachine"
    context = {"prod": "sales", "today": date.today()}

    # ── run param tree ────────────────────────────────────────────────────────
    param_tree    = ScheduleFactory.from_config(param_config)
    param_trigger = StepFunctionTrigger(state_machine_arn=STATE_MACHINE_ARN)
    param_results = param_trigger.trigger(param_tree, context)

    # ── run env tree ──────────────────────────────────────────────────────────
    env_tree    = EnvScheduleFactory.from_config(env_config)
    env_trigger = EnvStepFunctionTrigger(state_machine_arn=STATE_MACHINE_ARN)
    env_results = env_trigger.trigger(env_tree, context)

Payloads produced
json// param tree → daily/file1
{ "file_name": "file1", "query": "SELECT * FROM tabl_sales where date=2024-01-31" }

// param tree → monthly/file  (has secret)
{ "file_name": "file", "query": "SELECT * FROM tabl_sales where date=2024-01-31", "secret": "fixscr" }

// env tree → daily/file
{ "file_name": "file", "url": "https://api.example.com/data", "secret": "lambda" }
```

---

## Inheritance map
```
ScheduledJob         ◄── EnvScheduledJob       (adds url, format_date, secret to resolve())
ScheduleFactory      ◄── EnvScheduleFactory    (unwraps "env" key, creates EnvScheduledJobs)
StepFunctionTrigger  ◄── EnvStepFunctionTrigger (overrides _build_payload only)
Each subclass overrides only what changes — the composite tree structure, the run strategies, and the trigger loop are fully reused from the parent classes.
