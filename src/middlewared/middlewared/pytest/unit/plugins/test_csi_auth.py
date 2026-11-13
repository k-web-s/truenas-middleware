import asyncio
import sys
import types

from middlewared.csi.auth import default_authenticate_api_key


class FakeApiKeyService:
    def __init__(self, result=True):
        self.result = result

    async def authenticate(self, key):
        if self.result == 'raise':
            raise RuntimeError('boom')
        return {'id': 1} if self.result and key == 'good' else None


def install_fake_service(monkeypatch, service):
    module = types.ModuleType('middlewared.plugins.api_key')
    module.ApiKeyService = type(
        'ApiKeyService', (), {'instance': service},
    )
    monkeypatch.setitem(sys.modules, 'middlewared.plugins.api_key', module)


def test_default_authenticate_api_key(monkeypatch):
    install_fake_service(monkeypatch, FakeApiKeyService())

    assert asyncio.run(default_authenticate_api_key('good')) is True
    assert asyncio.run(default_authenticate_api_key('bad')) is False


def test_default_authenticate_api_key_error(monkeypatch):
    install_fake_service(monkeypatch, FakeApiKeyService(result='raise'))

    assert asyncio.run(default_authenticate_api_key('good')) is False
