"""Standalone public Receita Federal CNPJ client (BrasilAPI + ReceitaWS).

Zero simulated data. Zero Google/Serper dependencies. Zero personal-data helpers.
Includes:
- In-process minimum interval throttling (>= 1.0s).
- Optional cross-container distributed throttle hook (e.g. Apify named Key-Value Store)
  so simultaneous cloud runs share a global rate-limit window against BrasilAPI.
- Single HTTP 429 Retry-After backoff.
"""
from __future__ import annotations

import json
import re
import time
import urllib.error
import urllib.request
from typing import Any, Callable

USER_AGENT = "Qyxel-CNPJ-PJ-Lookup/1.1 (+public-pj-registry)"
GLOBAL_MIN_INTERVAL_SECONDS = 1.0
MAX_RETRY_AFTER_SECONDS = 5.0

_CNPJ_CACHE: dict[str, dict[str, Any]] = {}
_LAST_REQUEST_TS: float = 0.0
_DISTRIBUTED_THROTTLE_HOOK: Callable[[float], None] | None = None


def set_distributed_throttle_hook(hook: Callable[[float], None] | None) -> None:
    """Register an optional cross-container throttle callback receiving min_interval."""
    global _DISTRIBUTED_THROTTLE_HOOK
    _DISTRIBUTED_THROTTLE_HOOK = hook


def reset_state() -> None:
    """Reset in-memory cache, throttle clock, and hook (primarily for tests)."""
    global _LAST_REQUEST_TS, _DISTRIBUTED_THROTTLE_HOOK
    _CNPJ_CACHE.clear()
    _LAST_REQUEST_TS = 0.0
    _DISTRIBUTED_THROTTLE_HOOK = None


def sanitize_cnpj(cnpj_str: str) -> str:
    """Uppercase and drop punctuation, keeping letters (alphanumeric CNPJ, in use since July 2026)."""
    c = re.sub(r"[^0-9A-Z]", "", (cnpj_str or "").upper())
    # "CNPJ: 00.000.000/0001-91" is a common paste; the label is not part of the number.
    return c[4:] if len(c) == 18 and c.startswith("CNPJ") else c


def format_cnpj(cnpj_str: str) -> str:
    c = sanitize_cnpj(cnpj_str)
    if len(c) != 14:
        return cnpj_str
    return f"{c[:2]}.{c[2:5]}.{c[5:8]}/{c[8:12]}-{c[12:]}"


def is_valid_cnpj(cnpj_str: str) -> bool:
    c = sanitize_cnpj(cnpj_str)
    # 12 alphanumeric characters + 2 check digits, which are always numeric.
    if not re.fullmatch(r"[0-9A-Z]{12}[0-9]{2}", c) or len(set(c)) == 1:
        return False

    def _calc_digit(base: str, weights: list[int]) -> str:
        # Receita Federal rule: ASCII code minus 48, so "0"-"9" are 0-9 and "A" is 17.
        total = sum((ord(ch) - 48) * w for ch, w in zip(base, weights))
        rem = total % 11
        return "0" if rem < 2 else str(11 - rem)

    w1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
    w2 = [6] + w1
    d1 = _calc_digit(c[:12], w1)
    d2 = _calc_digit(c[:12] + d1, w2)
    return c[-2:] == d1 + d2


def format_brl(value: Any) -> str:
    try:
        num = float(str(value).replace(",", "."))
        return f"R$ {num:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    except Exception:
        return "Não informado"


def _throttle(min_interval: float, sleep_fn: Callable[[float], None]) -> None:
    global _LAST_REQUEST_TS
    interval = max(GLOBAL_MIN_INTERVAL_SECONDS, min_interval)
    if _DISTRIBUTED_THROTTLE_HOOK is not None:
        _DISTRIBUTED_THROTTLE_HOOK(interval)
    now = time.monotonic()
    wait = (_LAST_REQUEST_TS + interval) - now
    if _LAST_REQUEST_TS > 0 and wait > 0:
        sleep_fn(wait)
    _LAST_REQUEST_TS = time.monotonic()


def _http_get_json(
    url: str,
    timeout_seconds: float,
    min_interval: float,
    sleep_fn: Callable[[float], None],
    urlopen_fn: Callable[..., Any] = urllib.request.urlopen,
) -> tuple[int, dict[str, Any] | None, str]:
    """Fetch JSON with local + optional distributed throttling and a single HTTP 429 retry."""
    for attempt in range(2):
        _throttle(min_interval, sleep_fn)
        req = urllib.request.Request(
            url,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )
        try:
            with urlopen_fn(req, timeout=timeout_seconds) as resp:
                status = int(getattr(resp, "status", 200))
                raw_text = resp.read().decode("utf-8", errors="replace")
                if status != 200:
                    return status, None, f"http_{status}"
                try:
                    return 200, json.loads(raw_text), ""
                except json.JSONDecodeError:
                    return 200, None, "invalid_json"
        except urllib.error.HTTPError as exc:
            if exc.code == 429 and attempt == 0:
                retry_hdr = ""
                if getattr(exc, "headers", None):
                    retry_hdr = str(exc.headers.get("Retry-After") or "")
                try:
                    retry_wait = min(MAX_RETRY_AFTER_SECONDS, max(1.0, float(retry_hdr)))
                except ValueError:
                    retry_wait = 2.0
                sleep_fn(retry_wait)
                continue
            return exc.code, None, f"http_{exc.code}"
        except TimeoutError:
            return 0, None, "timeout"
        except Exception as exc:
            return 0, None, type(exc).__name__
    return 429, None, "rate_limited"


def fetch_cnpj_brasilapi(
    cnpj: str,
    timeout_seconds: float = 6.0,
    min_interval: float = GLOBAL_MIN_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    urlopen_fn: Callable[..., Any] = urllib.request.urlopen,
) -> dict[str, Any] | None:
    clean = sanitize_cnpj(cnpj)
    if not is_valid_cnpj(clean):
        return None
    if clean in _CNPJ_CACHE:
        return _CNPJ_CACHE[clean]
    status, data, _ = _http_get_json(
        f"https://brasilapi.com.br/api/cnpj/v1/{clean}",
        timeout_seconds=timeout_seconds,
        min_interval=min_interval,
        sleep_fn=sleep_fn,
        urlopen_fn=urlopen_fn,
    )
    if status == 200 and isinstance(data, dict) and data.get("razao_social"):
        data["_provider"] = "BrasilAPI (Receita Federal)"
        _CNPJ_CACHE[clean] = data
        return data
    return None


def fetch_cnpj_receitaws(
    cnpj: str,
    timeout_seconds: float = 6.0,
    min_interval: float = GLOBAL_MIN_INTERVAL_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    urlopen_fn: Callable[..., Any] = urllib.request.urlopen,
) -> dict[str, Any] | None:
    clean = sanitize_cnpj(cnpj)
    if not is_valid_cnpj(clean):
        return None
    status, raw, _ = _http_get_json(
        f"https://receitaws.com.br/v1/cnpj/{clean}",
        timeout_seconds=timeout_seconds,
        min_interval=min_interval,
        sleep_fn=sleep_fn,
        urlopen_fn=urlopen_fn,
    )
    if status == 200 and isinstance(raw, dict) and raw.get("status") == "OK":
        normalized = {
            "cnpj": clean,
            "razao_social": raw.get("nome", ""),
            "nome_fantasia": raw.get("fantasia", ""),
            "descricao_situacao_cadastral": raw.get("situacao", ""),
            "data_inicio_atividade": raw.get("abertura", ""),
            "porte": raw.get("porte", ""),
            "capital_social": raw.get("capital_social", 0),
            "cnae_fiscal_descricao": (raw.get("atividade_principal") or [{}])[0].get("text", ""),
            "municipio": raw.get("municipio", ""),
            "uf": raw.get("uf", ""),
            "_provider": "ReceitaWS (Receita Federal)",
        }
        _CNPJ_CACHE[clean] = normalized
        return normalized
    return None
