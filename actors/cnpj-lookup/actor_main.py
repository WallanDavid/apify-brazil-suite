"""Standalone LGPD-safe Apify Actor for on-demand Brazilian CNPJ (PJ-only) lookup.

v1.2 additions:
- True atomic cross-container mutex via Upstash Redis REST (`SET key token NX PX ms`)
  when `UPSTASH_REDIS_REST_URL` and `UPSTASH_REDIS_REST_TOKEN` are provided in env.
- Clean fallback to Apify named Key-Value Store best-effort gate when Upstash env vars
  are absent.
- Preserves zero simulated data, zero Serper, PJ-only LGPD filtering, max 25 CNPJs/run,
  and PAY_PER_EVENT charging strictly on valid HTTP 200 lookups.
"""
from __future__ import annotations

import asyncio
import json
import os
import time
import urllib.request
from typing import Any, Callable

from cnpj_client import (
    GLOBAL_MIN_INTERVAL_SECONDS,
    fetch_cnpj_brasilapi,
    fetch_cnpj_receitaws,
    format_brl,
    format_cnpj,
    is_valid_cnpj,
    sanitize_cnpj,
    set_distributed_throttle_hook,
)

MAX_CNPJS_PER_RUN = 25
MIN_DELAY_SECONDS = GLOBAL_MIN_INTERVAL_SECONDS
GLOBAL_RL_STORE_NAME = "qyxel-cnpj-global-rl"
GLOBAL_RL_RECORD_KEY = "last_upstream_ts"
UPSTASH_LOCK_KEY = "qyxel:cnpj:rl_lock"


class DistributedLockUnavailableError(RuntimeError):
    """Raised when the global Upstash Redis mutex cannot be acquired (fail-closed)."""


def make_upstash_atomic_gate(
    rest_url: str,
    rest_token: str,
    key: str = UPSTASH_LOCK_KEY,
    max_attempts: int = 8,
    urlopen_fn: Callable[..., Any] = urllib.request.urlopen,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Callable[[float], None]:
    """Build a strict fail-closed atomic mutex using Upstash Redis REST NX+PX."""
    base = rest_url.rstrip("/")

    def _gate(min_interval: float) -> None:
        ttl_ms = int(max(GLOBAL_MIN_INTERVAL_SECONDS, float(min_interval)) * 1000)
        payload = json.dumps(["SET", key, "1", "NX", "PX", str(ttl_ms)]).encode("utf-8")
        last_err = "lock_busy"
        for _ in range(max_attempts):
            req = urllib.request.Request(
                base,
                data=payload,
                headers={
                    "Authorization": f"Bearer {rest_token}",
                    "Content-Type": "application/json",
                },
                method="POST",
            )
            try:
                with urlopen_fn(req, timeout=4.0) as resp:
                    body = json.loads(resp.read().decode("utf-8"))
                    if body.get("result") == "OK":
                        return
                    last_err = "lock_busy"
            except Exception as exc:
                raise DistributedLockUnavailableError(f"global_rate_limit_unavailable:{type(exc).__name__}") from exc
            sleep_fn(max(0.25, ttl_ms / 2000.0))
        raise DistributedLockUnavailableError(f"global_rate_limit_unavailable:{last_err}")

    return _gate


def make_kv_distributed_gate(
    get_record_fn: Callable[[], dict[str, Any] | None],
    set_record_fn: Callable[[dict[str, Any]], None],
    clock_fn: Callable[[], float] = time.time,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Callable[[float], None]:
    """Build a best-effort cross-container throttle gate backed by a shared KV record."""

    def _gate(min_interval: float) -> None:
        interval = max(GLOBAL_MIN_INTERVAL_SECONDS, float(min_interval))
        try:
            rec = get_record_fn() or {}
            last_ts = float(rec.get("ts") or 0.0)
        except Exception:
            last_ts = 0.0
        now = clock_fn()
        wait = (last_ts + interval) - now
        if last_ts > 0 and wait > 0:
            sleep_fn(min(wait, 5.0))
        try:
            set_record_fn({"ts": clock_fn()})
        except Exception:
            pass

    return _gate


def project_pj_only(clean_cnpj: str, raw: dict[str, Any]) -> dict[str, Any]:
    """Return ONLY public legal-entity (PJ) fields — zero PF/personal data (LGPD-safe)."""
    return {
        "cnpj": format_cnpj(clean_cnpj),
        "valid_check_digits": True,
        "found": True,
        "source": str(raw.get("_provider") or "BrasilAPI (Receita Federal)"),
        "razao_social": str(raw.get("razao_social") or "").strip(),
        "nome_fantasia": str(raw.get("nome_fantasia") or "").strip(),
        "situacao_cadastral": str(raw.get("descricao_situacao_cadastral") or "").strip().upper(),
        "data_abertura": str(raw.get("data_inicio_atividade") or "").strip(),
        "porte": str(raw.get("porte") or "").strip(),
        "capital_social": format_brl(raw.get("capital_social", 0)),
        "cnae_principal": str(raw.get("cnae_fiscal_descricao") or "").strip(),
        "municipio": str(raw.get("municipio") or "").strip(),
        "uf": str(raw.get("uf") or "").strip(),
        "lgpd_scope": "public_pj_only_no_pf_data",
    }


async def run_actor(
    cnpjs: list[str],
    delay_seconds: float = MIN_DELAY_SECONDS,
    charge_fn: Callable[[str, int], Any] | None = None,
    fetch_primary: Callable[[str], dict[str, Any] | None] = fetch_cnpj_brasilapi,
    fetch_fallback: Callable[[str], dict[str, Any] | None] = fetch_cnpj_receitaws,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Validate, deduplicate, throttle, and look up public PJ data for up to 25 CNPJs."""
    delay = max(MIN_DELAY_SECONDS, float(delay_seconds))
    results: list[dict[str, Any]] = []
    seen: set[str] = set()
    upstream_calls = 0

    for raw_input in (cnpjs or [])[:MAX_CNPJS_PER_RUN]:
        clean = sanitize_cnpj(str(raw_input))
        if not clean or clean in seen:
            continue
        seen.add(clean)

        if not is_valid_cnpj(clean):
            results.append({
                "cnpj": str(raw_input).strip(),
                "valid_check_digits": False,
                "found": False,
                "error": "Invalid CNPJ check digits. Upstream API not called; not charged.",
            })
            continue

        if upstream_calls > 0:
            sleep_fn(delay)
        upstream_calls += 1

        try:
            raw = fetch_primary(clean) or fetch_fallback(clean)
        except DistributedLockUnavailableError:
            results.append({
                "cnpj": format_cnpj(clean),
                "valid_check_digits": True,
                "found": False,
                "error": "Global rate-limit lock unavailable (fail-closed). Upstream API not called; not charged.",
            })
            continue
        if not raw:
            results.append({
                "cnpj": format_cnpj(clean),
                "valid_check_digits": True,
                "found": False,
                "error": "Upstream public registry unavailable for this CNPJ. Not charged.",
            })
            continue

        results.append(project_pj_only(clean, raw))
        if charge_fn is not None:
            await charge_fn("cnpj-looked-up", 1)

    return results


async def main() -> None:
    from apify import Actor

    async with Actor:
        inp = await Actor.get_input() or {}
        cnpjs = inp.get("cnpjs") or []
        delay = inp.get("delaySeconds", MIN_DELAY_SECONDS)
        is_paying = os.environ.get("APIFY_USER_IS_PAYING", "false").lower() == "true"

        upstash_url = os.environ.get("UPSTASH_REDIS_REST_URL", "").strip()
        upstash_tok = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "").strip()

        if upstash_url and upstash_tok:
            set_distributed_throttle_hook(make_upstash_atomic_gate(upstash_url, upstash_tok))
        else:
            # Best-effort fallback via Apify named Key-Value Store
            try:
                loop = asyncio.get_running_loop()
                rl_store = await Actor.open_key_value_store(name=GLOBAL_RL_STORE_NAME)

                def _get_ts() -> dict[str, Any] | None:
                    fut = asyncio.run_coroutine_threadsafe(rl_store.get_value(GLOBAL_RL_RECORD_KEY), loop)
                    return fut.result(timeout=3.0)

                def _set_ts(val: dict[str, Any]) -> None:
                    fut = asyncio.run_coroutine_threadsafe(rl_store.set_value(GLOBAL_RL_RECORD_KEY, val), loop)
                    fut.result(timeout=3.0)

                set_distributed_throttle_hook(make_kv_distributed_gate(_get_ts, _set_ts))
            except Exception:
                set_distributed_throttle_hook(None)

        async def charge_event(event_name: str, count: int) -> None:
            if is_paying or hasattr(Actor, "charge"):
                await Actor.charge(event_name=event_name, count=count)

        rows = await run_actor(cnpjs, delay_seconds=delay, charge_fn=charge_event)
        for row in rows:
            await Actor.push_data(row)


if __name__ == "__main__":
    asyncio.run(main())
