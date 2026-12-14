import logging

import azure.identity
import azure.keyvault.secrets

from pyfabric_dev.mock_notebookutils import MockCredentials


class _FailingSecretClient:
    def __init__(self, *args, **kwargs):
        pass

    def get_secret(self, name):
        raise RuntimeError("vault unreachable")


def test_key_vault_fallback_warning_omits_secret_name(monkeypatch, caplog):
    monkeypatch.setattr(azure.keyvault.secrets, "SecretClient", _FailingSecretClient)
    monkeypatch.setattr(azure.identity, "DefaultAzureCredential", lambda: None)
    monkeypatch.setenv("MY_API_KEY", "env-value")

    with caplog.at_level(logging.WARNING, logger="pyfabric_dev.mock_notebookutils"):
        value = MockCredentials.getSecret("https://fake.vault.azure.net", "my-api-key")

    assert value == "env-value"
    assert "vault unreachable" in caplog.text
    assert "my-api-key" not in caplog.text
