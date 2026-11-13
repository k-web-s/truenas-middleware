import asyncio

import grpc
import pytest

from middlewared.csi.errors import InvalidArgument
from middlewared.csi.identity import Identity
from middlewared.csi.model import (
    CapacityRange,
    ExpandResult,
    ValidationResult,
    VolumeResult,
)
from middlewared.csi.proto import csi_pb2, csi_pb2_grpc
from middlewared.csi.servicer import CSIServicer

from csi_test_support import FakeBackend, make_config


class Aborted(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.code = code
        self.details = details


class FakeContext:
    async def abort(self, code, details):
        raise Aborted(code, details)


class FakeController:
    def __init__(self):
        self.request = None
        self.error = None
        self.result = VolumeResult(
            capacity_bytes=1024,
            volume_id='default:tank/csi/x',
            volume_context={'b64': 'encoded'},
        )

    async def create_volume(self, request):
        self.request = request
        if self.error:
            raise self.error
        return self.result

    async def delete_volume(self, request):
        self.request = request
        if self.error:
            raise self.error

    async def validate_volume_capabilities(self, request):
        self.request = request
        return ValidationResult(
            confirmed=True,
            volume_context={'k': 'v'},
            capabilities=list(request.volume_capabilities),
            parameters={'p': 'q'},
        )

    async def controller_expand_volume(self, request):
        self.request = request
        return ExpandResult(
            capacity_bytes=2048,
            node_expansion_required=True,
        )

    def controller_capabilities(self):
        return (1, 9, 13)


def mount_capability(mode=csi_pb2.VolumeCapability.AccessMode.SINGLE_NODE_WRITER):
    return csi_pb2.VolumeCapability(
        mount=csi_pb2.VolumeCapability.MountVolume(),
        access_mode=csi_pb2.VolumeCapability.AccessMode(mode=mode),
    )


def test_identity(monkeypatch):
    servicer = CSIServicer(FakeController(), Identity())
    context = FakeContext()

    info = asyncio.run(servicer.GetPluginInfo(
        csi_pb2.GetPluginInfoRequest(), context,
    ))
    assert info.name == 'truenas-csi.dravanet.net'
    assert info.vendor_version == '0.0.0'

    capabilities = asyncio.run(servicer.GetPluginCapabilities(
        csi_pb2.GetPluginCapabilitiesRequest(), context,
    ))
    types = [cap.WhichOneof('type') for cap in capabilities.capabilities]
    assert types == ['service', 'volume_expansion']
    assert capabilities.capabilities[0].service.type == (
        csi_pb2.PluginCapability.Service.CONTROLLER_SERVICE
    )

    probe = asyncio.run(servicer.Probe(csi_pb2.ProbeRequest(), context))
    assert isinstance(probe, csi_pb2.ProbeResponse)


def test_create_volume_translation():
    controller = FakeController()
    servicer = CSIServicer(controller, Identity())

    response = asyncio.run(servicer.CreateVolume(
        csi_pb2.CreateVolumeRequest(
            name='pvc-1',
            capacity_range=csi_pb2.CapacityRange(
                required_bytes=100, limit_bytes=200,
            ),
            volume_capabilities=[mount_capability()],
            parameters={'a': 'b'},
        ),
        FakeContext(),
    ))

    assert response.volume.capacity_bytes == 1024
    assert response.volume.volume_id == 'default:tank/csi/x'
    assert response.volume.volume_context == {'b64': 'encoded'}

    request = controller.request
    assert request.name == 'pvc-1'
    assert request.capacity_range == CapacityRange(100, 200)
    assert request.parameters == {'a': 'b'}
    assert len(request.volume_capabilities) == 1
    capability = request.volume_capabilities[0]
    assert capability.is_mount is True
    assert capability.is_block is False
    assert capability.access_mode == (
        csi_pb2.VolumeCapability.AccessMode.SINGLE_NODE_WRITER
    )


def test_create_volume_without_capacity_range():
    controller = FakeController()
    servicer = CSIServicer(controller, Identity())

    asyncio.run(servicer.CreateVolume(
        csi_pb2.CreateVolumeRequest(
            name='pvc-1',
            volume_capabilities=[csi_pb2.VolumeCapability(
                block=csi_pb2.VolumeCapability.BlockVolume(),
            )],
        ),
        FakeContext(),
    ))

    assert controller.request.capacity_range is None
    capability = controller.request.volume_capabilities[0]
    assert capability.is_block is True
    assert capability.is_mount is False


def test_error_mapping():
    controller = FakeController()
    controller.error = InvalidArgument('bad request')
    servicer = CSIServicer(controller, Identity())

    with pytest.raises(Aborted) as excinfo:
        asyncio.run(servicer.CreateVolume(
            csi_pb2.CreateVolumeRequest(
                name='pvc-1',
                volume_capabilities=[mount_capability()],
            ),
            FakeContext(),
        ))

    assert excinfo.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert excinfo.value.details == 'bad request'


def test_validate_volume_capabilities_response():
    controller = FakeController()
    servicer = CSIServicer(controller, Identity())
    capability = mount_capability()

    response = asyncio.run(servicer.ValidateVolumeCapabilities(
        csi_pb2.ValidateVolumeCapabilitiesRequest(
            volume_id='default:tank/csi/x',
            volume_capabilities=[capability],
            volume_context={'k': 'v'},
            parameters={'p': 'q'},
        ),
        FakeContext(),
    ))

    assert response.confirmed.volume_context == {'k': 'v'}
    assert response.confirmed.volume_capabilities == [capability]
    assert response.confirmed.parameters == {'p': 'q'}


def test_expand_volume_response():
    controller = FakeController()
    servicer = CSIServicer(controller, Identity())

    response = asyncio.run(servicer.ControllerExpandVolume(
        csi_pb2.ControllerExpandVolumeRequest(
            volume_id='default:tank/csi/x',
            capacity_range=csi_pb2.CapacityRange(
                required_bytes=1, limit_bytes=2,
            ),
        ),
        FakeContext(),
    ))

    assert response.capacity_bytes == 2048
    assert response.node_expansion_required is True
    assert controller.request.capacity_range == CapacityRange(1, 2)


def test_controller_get_capabilities():
    servicer = CSIServicer(FakeController(), Identity())

    response = asyncio.run(servicer.ControllerGetCapabilities(
        csi_pb2.ControllerGetCapabilitiesRequest(), FakeContext(),
    ))

    types = [capability.rpc.type for capability in response.capabilities]
    assert types == [1, 9, 13]


def _grpc_roundtrip():
    from middlewared.csi.controller import Controller
    from middlewared.csi import controller as controller_module
    from middlewared.csi.locks import VolumeLocks

    backend = FakeBackend()
    controller = Controller(make_config(), backend, VolumeLocks())

    async def run_roundtrip():
        original = controller_module.set_world_writable
        controller_module.set_world_writable = lambda path: None

        server = grpc.aio.server()
        servicer = CSIServicer(controller, Identity())
        csi_pb2_grpc.add_IdentityServicer_to_server(servicer, server)
        csi_pb2_grpc.add_ControllerServicer_to_server(servicer, server)
        port = server.add_insecure_port('127.0.0.1:0')
        await server.start()

        try:
            async with grpc.aio.insecure_channel(
                f'127.0.0.1:{port}',
            ) as channel:
                identity = csi_pb2_grpc.IdentityStub(channel)
                controller_stub = csi_pb2_grpc.ControllerStub(channel)

                info = await identity.GetPluginInfo(
                    csi_pb2.GetPluginInfoRequest(),
                )
                assert info.name == 'truenas-csi.dravanet.net'

                capabilities = await controller_stub.ControllerGetCapabilities(
                    csi_pb2.ControllerGetCapabilitiesRequest(),
                )
                assert [c.rpc.type for c in capabilities.capabilities] == [
                    1, 9, 13,
                ]

                created = await controller_stub.CreateVolume(
                    csi_pb2.CreateVolumeRequest(
                        name='pvc-grpc',
                        capacity_range=csi_pb2.CapacityRange(
                            required_bytes=1 << 30,
                            limit_bytes=1 << 30,
                        ),
                        volume_capabilities=[mount_capability()],
                    ),
                )
                assert created.volume.volume_id.startswith('default:tank/csi/')

                with pytest.raises(grpc.aio.AioRpcError) as excinfo:
                    await controller_stub.DeleteVolume(
                        csi_pb2.DeleteVolumeRequest(
                            volume_id='default:tank/other/x',
                        ),
                    )
                assert excinfo.value.code() == grpc.StatusCode.INVALID_ARGUMENT

                await controller_stub.DeleteVolume(
                    csi_pb2.DeleteVolumeRequest(
                        volume_id=created.volume.volume_id,
                    ),
                )
        finally:
            controller_module.set_world_writable = original
            await server.stop(None)

    asyncio.run(run_roundtrip())


def test_grpc_roundtrip():
    _grpc_roundtrip()
