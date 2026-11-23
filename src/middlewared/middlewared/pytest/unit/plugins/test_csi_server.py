import asyncio
import os
import socket
import stat
import textwrap

import grpc
import pytest

from middlewared.csi.proto import csi_pb2, csi_pb2_grpc
from middlewared.csi.server import CSIServer


async def authenticate_api_key(key):
    return key == 'secret'


def metadata(key='secret'):
    return (('authorization', f'Bearer {key}'),)


def write_config(tmp_path, listen):
    path = tmp_path / 'controller.yml'
    path.write_text(textwrap.dedent(f"""\
        schemaVersion: 1
        server:
          listen: {listen}
        configuration:
          configurations:
            default:
              dataset: tank/csi
              deletePolicy: delete
        """))
    return path


def test_unix_socket_lifecycle(tmp_path, monkeypatch):
    socket_path = tmp_path / 'csi.sock'
    config_path = write_config(tmp_path, f'unix:{socket_path}')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    async def scenario():
        server = CSIServer(authenticate_api_key=authenticate_api_key)
        await server.start()

        status = server.status()
        assert status['state'] == 'running'
        assert status['listen'] == f'unix:{socket_path}'

        info = os.stat(socket_path)
        assert stat.S_ISSOCK(info.st_mode)
        assert stat.S_IMODE(info.st_mode) == 0o660

        async with grpc.aio.insecure_channel(
            f'unix:{socket_path}',
        ) as channel:
            identity = csi_pb2_grpc.IdentityStub(channel)
            plugin = await identity.GetPluginInfo(
                csi_pb2.GetPluginInfoRequest(), metadata=metadata(),
            )
            assert plugin.name == 'truenas-csi.dravanet.net'

            controller = csi_pb2_grpc.ControllerStub(channel)
            capabilities = await controller.ControllerGetCapabilities(
                csi_pb2.ControllerGetCapabilitiesRequest(),
                metadata=metadata(),
            )
            assert [cap.rpc.type for cap in capabilities.capabilities] == [
                1, 5, 9, 13,
            ]

        await server.stop()
        assert server.status()['state'] == 'stopped'
        assert not os.path.exists(socket_path)

    asyncio.run(scenario())


def test_api_key_required(tmp_path, monkeypatch):
    socket_path = tmp_path / 'csi.sock'
    config_path = write_config(tmp_path, f'unix:{socket_path}')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    async def scenario():
        server = CSIServer(authenticate_api_key=authenticate_api_key)
        await server.start()

        try:
            async with grpc.aio.insecure_channel(
                f'unix:{socket_path}',
            ) as channel:
                identity = csi_pb2_grpc.IdentityStub(channel)

                with pytest.raises(grpc.aio.AioRpcError) as excinfo:
                    await identity.GetPluginInfo(
                        csi_pb2.GetPluginInfoRequest(),
                    )
                assert excinfo.value.code() == (
                    grpc.StatusCode.UNAUTHENTICATED
                )

                with pytest.raises(grpc.aio.AioRpcError) as excinfo:
                    await identity.GetPluginInfo(
                        csi_pb2.GetPluginInfoRequest(),
                        metadata=metadata('wrong'),
                    )
                assert excinfo.value.code() == (
                    grpc.StatusCode.UNAUTHENTICATED
                )

                plugin = await identity.GetPluginInfo(
                    csi_pb2.GetPluginInfoRequest(),
                    metadata=(('authorization', 'bearer secret'),),
                )
                assert plugin.name == 'truenas-csi.dravanet.net'
        finally:
            await server.stop()

    asyncio.run(scenario())


def test_missing_config_is_disabled(tmp_path, monkeypatch):
    monkeypatch.setenv(
        'TRUENAS_CSI_CONFIG', str(tmp_path / 'missing.yml'),
    )

    async def scenario():
        server = CSIServer()
        await server.start()

        status = server.status()
        assert status['state'] == 'disabled'
        assert status['error'] is None

        await server.stop()
        assert server.status()['state'] == 'stopped'

    asyncio.run(scenario())


def test_stale_unix_socket_is_replaced(tmp_path, monkeypatch):
    socket_path = tmp_path / 'csi.sock'
    config_path = write_config(tmp_path, f'unix:{socket_path}')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        stale.bind(str(socket_path))
    finally:
        stale.close()
    assert os.path.exists(socket_path)

    async def scenario():
        server = CSIServer()
        await server.start()
        assert server.status()['state'] == 'running'
        assert stat.S_ISSOCK(os.stat(socket_path).st_mode)
        await server.stop()
        assert not os.path.exists(socket_path)

    asyncio.run(scenario())


def test_non_socket_path_is_an_error(tmp_path, monkeypatch):
    socket_path = tmp_path / 'csi.sock'
    socket_path.write_text('regular file')
    config_path = write_config(tmp_path, f'unix:{socket_path}')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    async def scenario():
        server = CSIServer()
        await server.start()

        status = server.status()
        assert status['state'] == 'error'
        assert 'not a Unix socket' in status['error']
        assert socket_path.read_text() == 'regular file'

    asyncio.run(scenario())


def test_missing_socket_directory_is_an_error(tmp_path, monkeypatch):
    socket_path = tmp_path / 'missing' / 'csi.sock'
    config_path = write_config(tmp_path, f'unix:{socket_path}')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    async def scenario():
        server = CSIServer()
        await server.start()

        status = server.status()
        assert status['state'] == 'error'
        assert 'directory does not exist' in status['error']

    asyncio.run(scenario())


def test_tcp_listener_still_works(tmp_path, monkeypatch):
    config_path = write_config(tmp_path, '127.0.0.1:0')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    async def scenario():
        server = CSIServer()
        await server.start()

        assert server.status()['state'] == 'running'
        assert server.status()['listen'] == '127.0.0.1:0'

        await server.stop()
        assert server.status()['state'] == 'stopped'

    asyncio.run(scenario())


def test_reload_moves_unix_socket(tmp_path, monkeypatch):
    first = tmp_path / 'first.sock'
    second = tmp_path / 'second.sock'
    config_path = write_config(tmp_path, f'unix:{first}')
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', str(config_path))

    async def scenario():
        server = CSIServer()
        await server.start()
        assert os.path.exists(first)

        write_config(tmp_path, f'unix:{second}')
        await server.reload()

        status = server.status()
        assert status['state'] == 'running'
        assert status['listen'] == f'unix:{second}'
        assert not os.path.exists(first)
        assert os.path.exists(second)

        await server.stop()
        assert not os.path.exists(second)

    asyncio.run(scenario())
