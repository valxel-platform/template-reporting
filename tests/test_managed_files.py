"""The platform's managed files (flags.py, errors.py) as this component uses them."""

from reporting import errors


def test_errors_read_the_components_environment_and_flush(monkeypatch):
    import sentry_sdk

    seen: dict = {}
    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: seen.update(kw))
    monkeypatch.setattr(sentry_sdk, "set_tag", lambda *a: None)
    env = {"SENTRY_DSN": "https://k@example.invalid/1", errors._prefix() + "ENVIRONMENT": "staging"}
    assert errors.start_errors(env) is True
    assert seen["environment"] == "staging" and seen["send_default_pii"] is False
    errors.flush()
