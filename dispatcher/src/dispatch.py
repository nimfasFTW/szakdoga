from __future__ import annotations

import json
import logging
from typing import Any

import requests

from attempts import AttemptStore
from guard import IncidentGuard

logger = logging.getLogger("dispatcher")


class ResolverClient:
    def __init__(self, base_url: str, timeout_s: float = 180.0, http: Any = requests,
                 path: str = "/resolve") -> None:
        self._url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
        self._timeout = timeout_s
        self._http = http

    def resolve(self, action_request: dict) -> dict:
        try:
            r = self._http.post(self._url, json=action_request, timeout=self._timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            logger.error("resolver call failed: %r", e)
            return {"status": "error", "detail": {"reason": "resolver_unreachable", "error": repr(e)}}


def run_fast_loop(result: dict, resolver: ResolverClient, attempts: AttemptStore,
                  guard: IncidentGuard) -> dict:
    key = result["workload"]
    try:
        verdict = resolver.resolve(result["action_request"])
        status = verdict.get("status")
        if status == "resolved":
            attempts.reset(key)
        elif status == "unresolved":
            attempts.increment(key)
        logger.info("verdict %s", json.dumps({"workload": key, "playbook": result["playbook"],
                                              "attempt": result["action_request"]["context"]["attempt"],
                                              "verdict": verdict}, sort_keys=True))
        return verdict
    finally:
        guard.release(key)


def run_escalation(result: dict, llm_resolver: ResolverClient, attempts: AttemptStore,
                   llm_attempts: AttemptStore, guard: IncidentGuard) -> dict:
    key = result["workload"]
    try:
        verdict = llm_resolver.resolve(result["escalation_request"])
        status = verdict.get("status")
        if status == "resolved":
            attempts.reset(key)
            llm_attempts.reset(key)
        elif status == "unresolved":
            llm_attempts.increment(key)
        logger.info("verdict %s", json.dumps({"workload": key, "path": "llm",
                                              "incident": result["escalation_request"]["incident"],
                                              "verdict": verdict}, sort_keys=True))
        return verdict
    finally:
        guard.release(key)


def on_no_match(result: dict) -> None:
    logger.warning("no playbook for workload=%s (%s); giving up",
                   result.get("workload"), result.get("reason"))
