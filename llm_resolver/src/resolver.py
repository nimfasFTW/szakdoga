from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional, Sequence

from agent import AgentRun
from clock import Clock
from cluster import Cluster
from saturation import PrometheusSaturation
from tools import Toolkit
from verify import wait_until_healthy

logger = logging.getLogger("llm_resolver")

Investigate = Callable[[str, Sequence, int], AgentRun]


@dataclass(frozen=True)
class ResolverConfig:
    namespaces: frozenset[str]
    stable_s: float = 10.0
    poll_s: float = 2.0
    verify_timeout_s: float = 60.0
    max_steps: int = 20
    cpu_alerts: frozenset = frozenset({"ChaosPodCPUSaturated"})
    prometheus_url: Optional[str] = None
    max_cpu_util: float = 0.9
    max_replicas: int = 5
    max_mem_limits: int = 512
    max_mem_requests: int = 512
    max_cpu_limits: int = 500
    max_cpu_requests: int = 500


class ResolveError(Exception):

    def __init__(self, reason: str, **detail):
        super().__init__(reason)
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True)
class IncidentRequest:
    incident: str
    namespace: str
    kind: str
    name: str
    container: Optional[str] = None
    context: dict = field(default_factory=dict)

    @classmethod
    def from_dict(cls, d: dict) -> "IncidentRequest":
        try:
            t = d["target"]
            return cls(incident=d.get("incident", ""), namespace=t["namespace"], name=t["name"],
                       kind=t.get("kind", "Deployment"), container=t.get("container"),
                       context=dict(d.get("context") or {}))
        except (KeyError, TypeError, ValueError) as e:
            raise ResolveError("bad_request", missing_or_invalid=str(e)) from e


def build_prompt(req: IncidentRequest) -> str:
    lines = ["An alert fired. Investigate and fix the problem.", "",
             f"Affected workload: {req.kind} {req.name} in namespace {req.namespace}"]
    if req.container:
        lines.append(f"Container that alerted: {req.container}")
    lines.append(f"All your tools operate on namespace {req.namespace}.")
    if req.context:
        lines += ["", "Context from the alerting pipeline (JSON):",
                  json.dumps(req.context, indent=2, sort_keys=True, default=str)]
    return "\n".join(lines)


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def resolve(raw: dict, cluster: Cluster, cfg: ResolverConfig, clock: Clock,
            investigate: Investigate) -> dict:
    t0, started = clock.now(), _utcnow()
    base = {"incident": raw.get("incident"), "action": "llm_agent"}

    def verdict(status: str, applied: bool = False, applied_after_s=None, **detail) -> dict:
        return {**base, "status": status, "applied": applied, "detail": detail,
                "started_at": started, "finished_at": _utcnow(),
                "action_applied_after_s": applied_after_s, "duration_s": round(clock.now() - t0, 1)}

    try:
        req = IncidentRequest.from_dict(raw)
        if req.namespace not in cfg.namespaces:
            raise ResolveError("namespace_not_allowed", namespace=req.namespace)
        if req.kind != "Deployment":
            raise ResolveError("unsupported_target", kind=req.kind)
    except ResolveError as e:
        return verdict("error", reason=e.reason, **e.detail)

    saturation = PrometheusSaturation(cfg.prometheus_url) if cfg.prometheus_url else None
    toolkit = Toolkit(cluster, req.namespace, stable_s=cfg.stable_s, poll_s=cfg.poll_s, clock=clock,
                      saturation=saturation, max_cpu_util=cfg.max_cpu_util, max_replicas=cfg.max_replicas,
                      cpu_required=req.context.get("alertname") in cfg.cpu_alerts,
                      max_mem_limits=cfg.max_mem_limits, max_mem_requests=cfg.max_mem_requests,
                      max_cpu_limits=cfg.max_cpu_limits, max_cpu_requests=cfg.max_cpu_requests)
    try:
        run = investigate(build_prompt(req), toolkit.tools, cfg.max_steps)
    except Exception as e:
        logger.exception("agent could not start")
        return verdict("error", reason="agent_unavailable", error=repr(e))

    applied = bool(toolkit.changes)
    if run.error and not applied:
        return verdict("error", reason="agent_failed", error=run.error, steps=run.steps,
                       tool_calls=toolkit.calls)

    timeout = cfg.verify_timeout_s if applied else cfg.stable_s + 2 * cfg.poll_s
    result = wait_until_healthy(cluster, req.namespace, req.name, timeout_s=timeout,
                                stable_s=cfg.stable_s, poll_s=cfg.poll_s, clock=clock,
                                saturation=saturation, max_cpu_util=cfg.max_cpu_util,
                                cpu_required=req.context.get("alertname") in cfg.cpu_alerts)
    
    applied_after = round(toolkit.last_change_at - t0, 1) if toolkit.last_change_at is not None else None

    detail = {
        "summary": run.summary,
        "changes": toolkit.changes,
        "tool_calls": toolkit.calls,
        "llm": {"model": run.model, "steps": run.steps,
                "input_tokens": run.input_tokens, "output_tokens": run.output_tokens},
        "verification": result,
    }
    if run.error:
        detail["agent_error"] = run.error
    return verdict("resolved" if result["healthy"] else "unresolved", applied, applied_after, **detail)
