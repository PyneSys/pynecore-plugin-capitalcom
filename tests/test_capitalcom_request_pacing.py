"""Every REST request of a Capital.com user is spaced below the venue's rate limit.

Capital.com answers more than 10 requests per second per user with
``error.too-many.requests``. The pacing spaces the start of every request of
one user, across threads and processes, on a shared slot file.
"""

import asyncio
import os
import threading

import httpx
import pytest

from pynecore_capitalcom import CapitalCom, CapitalComConfig, rest
from pynecore_capitalcom.exceptions import CapitalComError

_REAL_PACE_REQUEST = rest._pace_request
_REAL_PACE_ENCRYPTION_KEY = rest._pace_encryption_key
_REAL_PACE_SESSION_CREATE = rest._pace_session_create


@pytest.fixture
def paced_clock(monkeypatch, tmp_path):
    """A frozen monotonic clock, recorded waits and a private slot directory."""
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(rest, '_pace_request', _REAL_PACE_REQUEST)
    monkeypatch.setattr(rest, '_pace_encryption_key', _REAL_PACE_ENCRYPTION_KEY)
    monkeypatch.setattr(rest, '_pace_session_create', _REAL_PACE_SESSION_CREATE)
    clock = {'now': 1000.0, 'waits': []}
    waits_lock = threading.Lock()

    def fake_sleep(seconds: float) -> None:
        with waits_lock:
            clock['waits'].append(seconds)

    monkeypatch.setattr('pynecore_capitalcom.rest.monotonic', lambda: clock['now'])
    monkeypatch.setattr('pynecore_capitalcom.rest.sleep', fake_sleep)
    _forget_slots()
    yield clock
    _forget_slots()


def _forget_slots() -> None:
    """Drop the process's open slots, as a separate process would not share them."""
    with rest._REQUEST_PACE_GUARD:
        for _lock, descriptor in rest._REQUEST_PACE_SLOTS.values():
            os.close(descriptor)
        rest._REQUEST_PACE_SLOTS.clear()


_KEY = rest._request_pace_key('u@example.com', 'k')


def __test_back_to_back_requests_are_spaced__(paced_clock):
    spacing = rest._REQUEST_MIN_SPACING_S
    for _ in range(3):
        rest._pace_request(_KEY)
    assert paced_clock['waits'] == [pytest.approx(spacing), pytest.approx(2 * spacing)]


def __test_spacing_stays_under_the_venue_limit__():
    assert 1.0 / rest._REQUEST_MIN_SPACING_S < 10.0


def __test_a_request_after_the_spacing_does_not_wait__(paced_clock):
    rest._pace_request(_KEY)
    paced_clock['now'] += rest._REQUEST_MIN_SPACING_S
    rest._pace_request(_KEY)
    assert paced_clock['waits'] == []


def __test_another_process_shares_the_slot_file__(paced_clock):
    rest._pace_request(_KEY)
    _forget_slots()
    rest._pace_request(_KEY)
    assert paced_clock['waits'] == [pytest.approx(rest._REQUEST_MIN_SPACING_S)]


def __test_users_are_paced_independently__(paced_clock):
    rest._pace_request(_KEY)
    rest._pace_request(rest._request_pace_key('other@example.com', 'k'))
    assert paced_clock['waits'] == []


def __test_concurrent_threads_take_distinct_slots__(paced_clock):
    spacing = rest._REQUEST_MIN_SPACING_S
    threads = [
        threading.Thread(target=rest._pace_request, args=(_KEY,))
        for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(paced_clock['waits']) == [
        pytest.approx(spacing * slot) for slot in range(1, 8)
    ]


def __test_a_slot_from_before_a_reboot_is_dropped__(paced_clock):
    rest._pace_request(_KEY)
    paced_clock['now'] -= 10_000.0
    rest._pace_request(_KEY)
    assert paced_clock['waits'] == []


def __test_pace_key_is_the_login_user__():
    assert rest._request_pace_key(' U@Example.com ', 'k1') == rest._request_pace_key(
        'u@example.com', 'k2')
    assert rest._request_pace_key('', 'k1') != rest._request_pace_key('', 'k2')


def __test_every_rest_call_is_paced_before_the_send__(monkeypatch):
    broker = CapitalCom(config=CapitalComConfig(
        demo=True, user_email="u@example.com", api_key="k", api_password="p"))
    events: list[str] = []
    monkeypatch.setattr(
        rest, '_pace_request',
        lambda pace_key: events.append('pace' if pace_key == _KEY else 'wrong key'),
    )

    def fake_get(_url, **_kwargs):
        events.append('send')
        return httpx.Response(200, json={'positions': []})

    monkeypatch.setattr(rest._HTTP_CLIENT, 'get', fake_get)
    monkeypatch.setattr(broker, '_refresh_session_if_stale', lambda: None)
    asyncio.run(broker._call("positions", method="get"))
    assert events == ['pace', 'send']


_API_KEY = b'\x01' * 32


@pytest.mark.parametrize('pace', [_REAL_PACE_ENCRYPTION_KEY, _REAL_PACE_SESSION_CREATE])
def __test_logins_of_separate_processes_are_a_venue_interval_apart__(paced_clock, pace):
    """Both login requests of a second process wait out the first one's second."""
    pace(_API_KEY)
    _forget_slots()
    pace(_API_KEY)
    assert paced_clock['waits'] == [pytest.approx(rest._SESSION_CREATE_MIN_INTERVAL_S)]
    assert rest._SESSION_CREATE_MIN_INTERVAL_S > 1.0


def __test_login_slots_do_not_take_request_slots__(paced_clock):
    rest._pace_encryption_key(_API_KEY)
    rest._pace_session_create(_API_KEY)
    rest._pace_request(_KEY)
    assert paced_clock['waits'] == []


_THROTTLED = CapitalComError("API error occured: error.too-many.requests")
_REFUSED = CapitalComError("API error occured: error.invalid.details")
_KEY_ANSWER = {'encryptionKey': 'key', 'timeStamp': 1}
_SESSION_ANSWER = {'currentAccountId': '9374'}
_KEY_STEP = ['key slot', 'get session/encryptionKey']
_LOGIN_STEP = ['session slot', 'post session']


@pytest.fixture
def login(monkeypatch):
    """Run one login against scripted answers; returns the broker and what it did."""
    monkeypatch.setattr(rest, 'encrypt_password', lambda *_args: 'encrypted')
    events: list[str] = []
    monkeypatch.setattr(rest, '_pace_encryption_key', lambda _key: events.append('key slot'))
    monkeypatch.setattr(rest, '_pace_session_create', lambda _key: events.append('session slot'))
    answers: list[dict | Exception] = []

    class _LoginBroker(CapitalCom):
        def __call__(self, endpoint: str, *, data: dict | None = None,
                     method: str = 'post', _level: int = 0) -> dict:
            events.append(f"{method} {endpoint}")
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

    broker = _LoginBroker(config=CapitalComConfig(
        demo=True, user_email="u@example.com", api_key="k", api_password="p"))

    def run(*scripted: dict | Exception) -> tuple[CapitalCom, list[str]]:
        answers.extend(scripted)
        broker._perform_session_login()
        return broker, events

    run.events = events
    return run


@pytest.mark.parametrize('answers, steps', [
    ([_KEY_ANSWER, _THROTTLED, _KEY_ANSWER, _SESSION_ANSWER],
     _KEY_STEP + _LOGIN_STEP + _KEY_STEP + _LOGIN_STEP),
    ([_THROTTLED, _KEY_ANSWER, _SESSION_ANSWER], _KEY_STEP + _KEY_STEP + _LOGIN_STEP),
    ([_THROTTLED, _THROTTLED, _KEY_ANSWER, _SESSION_ANSWER],
     _KEY_STEP + _KEY_STEP + _KEY_STEP + _LOGIN_STEP),
], ids=['session refused', 'key refused', 'key refused twice'])
def __test_throttled_login_is_repeated_each_request_in_its_slot__(login, answers, steps):
    """A login the venue throttled at either request is repeated, each request after its slot."""
    broker, events = login(*answers)
    assert events == steps
    assert broker.account_id == 'capitalcom-demo-9374'


@pytest.mark.parametrize('answers, requests', [
    ([_THROTTLED] * 3, 3), ([_REFUSED], 1),
], ids=['throttled to the end', 'credentials refused'])
def __test_login_gives_up_when_repeating_cannot_help__(login, answers, requests):
    """Repeats are bounded, and an answer other than the rate limit is never repeated."""
    with pytest.raises(CapitalComError):
        login(*answers)
    assert login.events.count('get session/encryptionKey') == requests
