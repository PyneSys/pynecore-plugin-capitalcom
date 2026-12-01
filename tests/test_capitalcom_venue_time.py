"""The venue clock read the core measures the local clock against.

``fetch_venue_time`` reads the unauthenticated ``GET /api/v1/time`` of the
configured REST host, once per call. A transient fault must surface as
:class:`~pynecore.core.broker.exceptions.ExchangeConnectionError` (the core
retries it), anything else as another exception, and the read must neither
send the account's credentials nor touch the session state.
"""

import asyncio

import httpx
import pytest

from pynecore.core.broker.exceptions import ExchangeConnectionError
from pynecore.core.broker.models import VenueTime

from pynecore_capitalcom import CapitalCom, CapitalComConfig
from pynecore_capitalcom import rest as rest_mod
from pynecore_capitalcom.helpers import URL, URL_DEMO
from pynecore_capitalcom.rest import _HTTP_CLIENT

SERVER_MS = 1_764_500_000_123


def _broker(**overrides) -> CapitalCom:
    config = dict(demo=True, user_email="u@example.com", api_key="k", api_password="p")
    config.update(overrides)
    return CapitalCom(config=CapitalComConfig(**config))


def _answer(status: int = 200, **kwargs) -> httpx.Response:
    return httpx.Response(status, request=httpx.Request('GET', URL_DEMO), **kwargs)


class _Recorder:
    """Stands in for the pooled client's ``get`` and records every request."""

    def __init__(self, answer: httpx.Response | Exception):
        self.answer = answer
        self.calls: list[tuple[str, dict]] = []

    def __call__(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture(autouse=True)
def no_override(monkeypatch):
    monkeypatch.delenv("PYNE_CAPITALCOM_REST_URL", raising=False)


def _install(monkeypatch, answer: httpx.Response | Exception) -> _Recorder:
    recorder = _Recorder(answer)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', recorder)
    return recorder


def __test_good_answer_is_the_server_time_in_ms__(monkeypatch):
    recorder = _install(monkeypatch, _answer(json={'serverTime': SERVER_MS}))
    answer = asyncio.run(_broker().fetch_venue_time())
    assert answer == VenueTime(server_ms=SERVER_MS, resolution_ms=1)
    assert [url for url, _ in recorder.calls] == [URL_DEMO + '/api/v1/time']


def __test_live_config_reads_the_live_host__(monkeypatch):
    recorder = _install(monkeypatch, _answer(json={'serverTime': SERVER_MS}))
    asyncio.run(_broker(demo=False).fetch_venue_time())
    assert [url for url, _ in recorder.calls] == [URL + '/api/v1/time']


def __test_endpoint_override_is_honoured__(monkeypatch):
    monkeypatch.setenv("PYNE_CAPITALCOM_REST_URL", "https://localhost:47011")
    recorder = _install(monkeypatch, _answer(json={'serverTime': SERVER_MS}))
    asyncio.run(_broker().fetch_venue_time())
    assert [url for url, _ in recorder.calls] == ["https://localhost:47011/api/v1/time"]


def __test_every_call_is_one_fresh_request__(monkeypatch):
    recorder = _install(monkeypatch, _answer(json={'serverTime': SERVER_MS}))
    broker = _broker()
    asyncio.run(broker.fetch_venue_time())
    recorder.answer = _answer(json={'serverTime': SERVER_MS + 5})
    second = asyncio.run(broker.fetch_venue_time())
    assert len(recorder.calls) == 2
    assert second.server_ms == SERVER_MS + 5


def __test_no_credentials_and_no_session_state__(monkeypatch):
    broker = _broker()
    broker.security_token = 'sec-A'
    broker.cst_token = 'cst-B'
    generation = broker._session_generation
    deadlines = (broker._security_token_deadline, broker._cst_token_deadline,
                 broker._session_token_expiry_ts)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("the venue time read must not touch the session")

    monkeypatch.setattr(broker, '_refresh_session_if_stale', forbidden)
    monkeypatch.setattr(broker, 'create_session', forbidden)
    monkeypatch.setattr(rest_mod, '_pace_request', forbidden)
    # A rotation header on the answer must not be applied either
    recorder = _install(monkeypatch, _answer(
        json={'serverTime': SERVER_MS},
        headers={'X-SECURITY-TOKEN': 'sec-rotated', 'CST': 'cst-rotated'},
    ))

    asyncio.run(broker.fetch_venue_time())

    (_url, kwargs), = recorder.calls
    sent = {name.lower() for name in (kwargs.get('headers') or {})}
    assert not sent & {'x-cap-api-key', 'x-security-token', 'cst', 'authorization'}
    assert (broker.security_token, broker.cst_token) == ('sec-A', 'cst-B')
    assert broker._session_generation == generation
    assert (broker._security_token_deadline, broker._cst_token_deadline,
            broker._session_token_expiry_ts) == deadlines


@pytest.mark.parametrize('fault', [
    httpx.ConnectError("refused"),
    httpx.ReadTimeout("read timeout"),
    httpx.RemoteProtocolError("peer closed"),
], ids=['connect', 'timeout', 'protocol'])
def __test_transport_fault_is_a_connection_error__(monkeypatch, fault):
    _install(monkeypatch, fault)
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(_broker().fetch_venue_time())


@pytest.mark.parametrize('status', [500, 502, 503, 504, 429])
def __test_gateway_error_or_throttle_is_a_connection_error__(monkeypatch, status):
    _install(monkeypatch, _answer(status, text="<html>504 Gateway Time-out</html>"))
    with pytest.raises(ExchangeConnectionError):
        asyncio.run(_broker().fetch_venue_time())


@pytest.mark.parametrize('answer', [
    _answer(text="<html>maintenance</html>"),
    _answer(json=[SERVER_MS]),
    _answer(json={}),
    _answer(json={'serverTime': None}),
    _answer(json={'serverTime': str(SERVER_MS)}),
    _answer(json={'serverTime': True}),
    _answer(json={'serverTime': SERVER_MS + 0.5}),
    _answer(json={'serverTime': 0}),
    _answer(json={'serverTime': -5}),
    _answer(400, json={'errorCode': 'error.invalid.request'}),
    _answer(404, json={'errorCode': 'error.not-found'}),
], ids=['html', 'list-root', 'no-field', 'null', 'string', 'bool', 'fraction', 'zero',
        'negative', 'http-400', 'http-404'])
def __test_malformed_answer_is_not_a_connection_error__(monkeypatch, answer):
    _install(monkeypatch, answer)
    with pytest.raises(Exception) as caught:
        asyncio.run(_broker().fetch_venue_time())
    assert not isinstance(caught.value, ExchangeConnectionError)
    assert not isinstance(caught.value, AssertionError)
