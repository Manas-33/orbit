from orbit_worker.config import load_config


def test_load_config_defaults(monkeypatch):
    monkeypatch.delenv("ORBIT_SCHEDULER_ADDR", raising=False)
    monkeypatch.delenv("ORBIT_API_KEY", raising=False)

    config = load_config()

    assert config.scheduler_addr == "localhost:9090"
    assert config.api_key == "orbit-dev-key"
    assert config.capacity == 1
