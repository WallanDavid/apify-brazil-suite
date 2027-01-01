"""Release-gate unit & external-failure tests for standalone Brazil CNPJ Actor."""
from __future__ import annotations

import asyncio
import io
import json
import urllib.error
from pathlib import Path

import pytest

import actor_main
import cnpj_client


def _sample_raw() -> dict:
    return {
        "cnpj": "00000000000191",
        "razao_social": "BANCO DO BRASIL SA",
        "nome_fantasia": "DIRECAO GERAL",
        "descricao_situacao_cadastral": "ATIVA",
        "data_inicio_atividade": "1966-08-01",
        "porte": "DEMAIS",
        "capital_social": 120000000000,
        "cnae_fiscal_descricao": "Bancos múltiplos, com carteira comercial",
        "municipio": "BRASILIA",
        "uf": "DF",
        "email": "private-person@example.com",
        "ddd_telefone_1": "6134939002",
        "qsa": [{"nome_socio": "FULANO DE TAL", "cnpj_cpf_do_socio": "***123456**"}],
        "_provider": "BrasilAPI (Receita Federal)",
    }


class _FakeResp:
    def __init__(self, status: int, body: str) -> None:
        self.status = status
        self._body = body.encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_no_fake_data_or_serper_references_in_package() -> None:
    root = Path(__file__).resolve().parent
    for fname in ("actor_main.py", "cnpj_client.py"):
        src = (root / fname).read_text(encoding="utf-8")
        for forbidden in ("NOMES_SOCIOS_BRASIL", "KNOWN_PARTNERS_DB", "get_corporate_intelligence", "serper"):
            assert forbidden not in src, f"{forbidden} found in {fname}"


def test_invalid_cnpj_is_rejected_without_upstream_or_charge() -> None:
    charged, calls = [], []

    async def fake_charge(name: str, count: int) -> None:
        charged.append((name, count))

    out = asyncio.run(
        actor_main.run_actor(
            ["11.111.111/1111-11", "000"],
            charge_fn=fake_charge,
            fetch_primary=lambda c: calls.append(c) or _sample_raw(),
            fetch_fallback=lambda c: calls.append(c) or _sample_raw(),
            sleep_fn=lambda _: None,
        )
    )
    assert all(r["found"] is False and r["valid_check_digits"] is False for r in out)
    assert calls == [] and charged == []


def test_valid_cnpj_strips_personal_data_dedupes_and_charges_once() -> None:
    charged, calls = [], []

    async def fake_charge(name: str, count: int) -> None:
        charged.append((name, count))

    out = asyncio.run(
        actor_main.run_actor(
            ["00.000.000/0001-91", "00000000000191"],
            charge_fn=fake_charge,
            fetch_primary=lambda c: calls.append(c) or _sample_raw(),
            fetch_fallback=lambda _: None,
            sleep_fn=lambda _: None,
        )
    )
    assert len(out) == 1 and calls == ["00000000000191"] and charged == [("cnpj-looked-up", 1)]
    row = out[0]
    assert row["lgpd_scope"] == "public_pj_only_no_pf_data"
    for forbidden in ("qsa", "socios", "socio_principal", "email", "ddd_telefone_1", "cpf"):
        assert forbidden not in row


def test_batch_cap_respects_max_25() -> None:
    inputs = [f"{i:014d}" for i in range(1, 35)]
    out = asyncio.run(
        actor_main.run_actor(inputs, fetch_primary=lambda _: None, fetch_fallback=lambda _: None, sleep_fn=lambda _: None)
    )
    assert len(out) == 25


def test_http_429_retries_with_retry_after_and_succeeds() -> None:
    cnpj_client.reset_state()
    attempts = {"n": 0}
    sleeps: list[float] = []

    def fake_urlopen(req, timeout=5.0):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", {"Retry-After": "3"}, io.BytesIO(b""))
        return _FakeResp(200, json.dumps(_sample_raw()))

    data = cnpj_client.fetch_cnpj_brasilapi("00000000000191", sleep_fn=sleeps.append, urlopen_fn=fake_urlopen)
    assert data is not None and data["razao_social"] == "BANCO DO BRASIL SA"
    assert attempts["n"] == 2
    assert 3.0 in sleeps


def test_timeout_and_invalid_json_fail_cleanly_without_charge() -> None:
    cnpj_client.reset_state()

    def raise_timeout(req, timeout=5.0):
        raise TimeoutError("timed out")

    def bad_json(req, timeout=5.0):
        return _FakeResp(200, "{broken-json")

    assert cnpj_client.fetch_cnpj_brasilapi("00000000000191", sleep_fn=lambda _: None, urlopen_fn=raise_timeout) is None
    assert cnpj_client.fetch_cnpj_brasilapi("00000000000191", sleep_fn=lambda _: None, urlopen_fn=bad_json) is None

    charged = []

    async def fake_charge(name: str, count: int) -> None:
        charged.append((name, count))

    out = asyncio.run(
        actor_main.run_actor(
            ["00.000.000/0001-91"],
            charge_fn=fake_charge,
            fetch_primary=lambda _: None,
            fetch_fallback=lambda _: None,
            sleep_fn=lambda _: None,
        )
    )
    assert out[0]["found"] is False and charged == []


def test_distributed_kv_gate_throttles_cross_container_calls() -> None:
    store = {"ts": 100.0}
    sleeps: list[float] = []
    now = {"t": 100.3}

    gate = actor_main.make_kv_distributed_gate(
        get_record_fn=lambda: dict(store),
        set_record_fn=lambda val: store.update(val),
        clock_fn=lambda: now["t"],
        sleep_fn=sleeps.append,
    )
    cnpj_client.reset_state()
    cnpj_client.set_distributed_throttle_hook(gate)
    gate(1.0)
    assert sleeps and abs(sleeps[0] - 0.7) < 0.01
    assert store["ts"] == 100.3
    cnpj_client.reset_state()


def test_upstash_atomic_gate_acquires_nx_px_and_backs_off() -> None:
    calls = {"n": 0}
    sleeps: list[float] = []

    def fake_urlopen(req, timeout=4.0):
        calls["n"] += 1
        body = json.loads(req.data.decode("utf-8"))
        assert body[0] == "SET" and body[3] == "NX" and body[4] == "PX"
        res = {"result": None if calls["n"] == 1 else "OK"}
        return _FakeResp(200, json.dumps(res))

    gate = actor_main.make_upstash_atomic_gate(
        "https://example.upstash.io",
        "dummy_tok",
        urlopen_fn=fake_urlopen,
        sleep_fn=sleeps.append,
    )
    gate(1.0)
    assert calls["n"] == 2
    assert len(sleeps) == 1


def test_upstash_atomic_gate_fails_closed_without_upstream_or_charge() -> None:
    def boom(req, timeout=4.0):
        raise TimeoutError("upstash down")

    gate = actor_main.make_upstash_atomic_gate(
        "https://example.upstash.io",
        "dummy_tok",
        urlopen_fn=boom,
        sleep_fn=lambda _: None,
    )
    cnpj_client.reset_state()
    cnpj_client.set_distributed_throttle_hook(gate)

    charged = []
    upstream_called = []

    async def fake_charge(name: str, count: int) -> None:
        charged.append((name, count))

    def fake_fetch(c: str):
        # Invoke the real throttle hook path via cnpj_client._throttle
        cnpj_client._throttle(1.0, lambda _: None)
        upstream_called.append(c)
        return _sample_raw()

    out = asyncio.run(
        actor_main.run_actor(
            ["00.000.000/0001-91"],
            charge_fn=fake_charge,
            fetch_primary=fake_fetch,
            fetch_fallback=fake_fetch,
            sleep_fn=lambda _: None,
        )
    )
    cnpj_client.reset_state()
    assert out[0]["found"] is False
    assert "fail-closed" in out[0]["error"]
    assert upstream_called == []
    assert charged == []


# 12.ABC.345/01DE-35 is the worked example published by Receita Federal and Serpro.
@pytest.mark.parametrize(
    "raw", ["12.ABC.345/01DE-35", "12ABC34501DE35", "12.abc.345/01de-35", " CNPJ: 12.ABC.345/01DE-35 "]
)
def test_alphanumeric_cnpj_is_valid_in_any_notation(raw: str) -> None:
    assert cnpj_client.sanitize_cnpj(raw) == "12ABC34501DE35"
    assert cnpj_client.is_valid_cnpj(raw)
    assert cnpj_client.format_cnpj(raw) == "12.ABC.345/01DE-35"


def test_first_alphanumeric_cnpj_ever_issued_is_valid() -> None:
    # A Banco do Brasil branch, announced by Receita Federal on 2026-07-31.
    assert cnpj_client.is_valid_cnpj("00.000.000/E08G-12")


@pytest.mark.parametrize("raw", ["00.000.000/0001-91", "00000000000191", "CNPJ 00.000.000/0001-91"])
def test_numeric_cnpj_is_still_valid(raw: str) -> None:
    assert cnpj_client.is_valid_cnpj(raw)
    assert cnpj_client.format_cnpj(raw) == "00.000.000/0001-91"


@pytest.mark.parametrize(
    "raw",
    [
        "12ABC34501DE36",  # wrong second check digit
        "12ABC34501DE45",  # wrong first check digit
        "12ABD34501DE35",  # one letter changed
        "12ABC34501DE3A",  # check digits must be numeric
        "12ABC34501DE3",  # too short
        "12ABC34501DE350",  # too long
        "12ÁBC34501DE35",  # accented letter is not part of the format
        "00000000000000",
        "",
    ],
)
def test_malformed_cnpj_is_rejected(raw: str) -> None:
    assert not cnpj_client.is_valid_cnpj(raw)


def test_alphanumeric_cnpj_reaches_both_providers_with_letters() -> None:
    cnpj_client.reset_state()
    urls: list[str] = []

    def not_found(req, timeout=5.0):
        urls.append(req.full_url)
        raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {}, io.BytesIO(b""))

    for fetch in (cnpj_client.fetch_cnpj_brasilapi, cnpj_client.fetch_cnpj_receitaws):
        assert fetch("12.abc.345/01de-35", sleep_fn=lambda _: None, urlopen_fn=not_found) is None
    assert urls == [
        "https://brasilapi.com.br/api/cnpj/v1/12ABC34501DE35",
        "https://receitaws.com.br/v1/cnpj/12ABC34501DE35",
    ]


def test_alphanumeric_cnpj_dedupes_and_charges_once() -> None:
    charged, calls = [], []

    async def fake_charge(name: str, count: int) -> None:
        charged.append((name, count))

    out = asyncio.run(
        actor_main.run_actor(
            ["12.ABC.345/01DE-35", "12abc34501de35"],
            charge_fn=fake_charge,
            fetch_primary=lambda c: calls.append(c) or _sample_raw(),
            fetch_fallback=lambda _: None,
            sleep_fn=lambda _: None,
        )
    )
    assert [r["cnpj"] for r in out] == ["12.ABC.345/01DE-35"]
    assert calls == ["12ABC34501DE35"] and charged == [("cnpj-looked-up", 1)]
