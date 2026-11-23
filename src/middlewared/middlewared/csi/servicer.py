"""gRPC servicer bridging the CSI protobuf and the domain controller."""

import logging

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from .errors import CSIError
from .model import (
    CapacityRange,
    ControllerExpandVolumeRequest,
    CreateSnapshotRequest,
    CreateVolumeRequest,
    DeleteSnapshotRequest,
    DeleteVolumeRequest,
    ValidateVolumeCapabilitiesRequest,
    VolumeCapability,
    VolumeContentSource,
)
from .proto import csi_pb2, csi_pb2_grpc


logger = logging.getLogger(__name__)


_STATUS_CODES = {
    'INVALID_ARGUMENT': grpc.StatusCode.INVALID_ARGUMENT,
    'NOT_FOUND': grpc.StatusCode.NOT_FOUND,
    'ALREADY_EXISTS': grpc.StatusCode.ALREADY_EXISTS,
    'FAILED_PRECONDITION': grpc.StatusCode.FAILED_PRECONDITION,
    'OUT_OF_RANGE': grpc.StatusCode.OUT_OF_RANGE,
    'UNAVAILABLE': grpc.StatusCode.UNAVAILABLE,
    'INTERNAL': grpc.StatusCode.INTERNAL,
}


def _capacity_range(message):
    if not message.HasField('capacity_range'):
        return None
    value = message.capacity_range
    return CapacityRange(
        required_bytes=value.required_bytes,
        limit_bytes=value.limit_bytes,
    )


def _capability(message):
    return VolumeCapability(
        is_block=message.HasField('block'),
        is_mount=message.HasField('mount'),
        access_mode=(
            message.access_mode.mode
            if message.HasField('access_mode') else 0
        ),
    )


def _content_source(message):
    if not message.HasField('volume_content_source'):
        return None

    source = message.volume_content_source
    kind = source.WhichOneof('type')
    if kind == 'snapshot':
        return VolumeContentSource(
            kind='snapshot',
            id=source.snapshot.snapshot_id,
        )
    if kind == 'volume':
        return VolumeContentSource(
            kind='volume',
            id=source.volume.volume_id,
        )
    return VolumeContentSource(kind='', id='')


def _snapshot_message(result):
    return csi_pb2.Snapshot(
        size_bytes=result.size_bytes,
        snapshot_id=result.snapshot_id,
        source_volume_id=result.source_volume_id,
        creation_time=Timestamp(seconds=result.creation_time),
        ready_to_use=result.ready_to_use,
    )


class CSIServicer(
    csi_pb2_grpc.IdentityServicer,
    csi_pb2_grpc.ControllerServicer,
):
    def __init__(self, controller, identity):
        self.controller = controller
        self.identity = identity

    async def _run(self, method, context, *args):
        try:
            return await method(*args)
        except CSIError as error:
            await context.abort(
                _STATUS_CODES.get(error.code, grpc.StatusCode.INTERNAL),
                str(error),
            )
        except Exception:
            logger.exception('CSI request failed')
            await context.abort(
                grpc.StatusCode.INTERNAL, 'Internal error',
            )

    # ------------------------------------------------------------------
    # Identity

    async def GetPluginInfo(self, request, context):
        info = self.identity.plugin_info()
        return csi_pb2.GetPluginInfoResponse(
            name=info['name'],
            vendor_version=info['vendor_version'],
        )

    async def GetPluginCapabilities(self, request, context):
        capabilities = [
            csi_pb2.PluginCapability(
                service=csi_pb2.PluginCapability.Service(
                    type=csi_pb2.PluginCapability.Service.CONTROLLER_SERVICE,
                ),
            ),
            csi_pb2.PluginCapability(
                volume_expansion=csi_pb2.PluginCapability.VolumeExpansion(
                    type=csi_pb2.PluginCapability.VolumeExpansion.ONLINE,
                ),
            ),
        ]
        return csi_pb2.GetPluginCapabilitiesResponse(
            capabilities=capabilities,
        )

    async def Probe(self, request, context):
        return csi_pb2.ProbeResponse()

    # ------------------------------------------------------------------
    # Controller

    async def CreateVolume(self, request, context):
        result = await self._run(
            self.controller.create_volume,
            context,
            CreateVolumeRequest(
                name=request.name,
                capacity_range=_capacity_range(request),
                volume_capabilities=tuple(
                    _capability(capability)
                    for capability in request.volume_capabilities
                ),
                parameters=dict(request.parameters),
                volume_content_source=_content_source(request),
            ),
        )
        return csi_pb2.CreateVolumeResponse(
            volume=csi_pb2.Volume(
                capacity_bytes=result.capacity_bytes,
                volume_id=result.volume_id,
                volume_context=result.volume_context,
            ),
        )

    async def DeleteVolume(self, request, context):
        await self._run(
            self.controller.delete_volume,
            context,
            DeleteVolumeRequest(volume_id=request.volume_id),
        )
        return csi_pb2.DeleteVolumeResponse()

    async def ValidateVolumeCapabilities(self, request, context):
        result = await self._run(
            self.controller.validate_volume_capabilities,
            context,
            ValidateVolumeCapabilitiesRequest(
                volume_id=request.volume_id,
                volume_capabilities=tuple(
                    _capability(capability)
                    for capability in request.volume_capabilities
                ),
                volume_context=dict(request.volume_context),
                parameters=dict(request.parameters),
            ),
        )

        if not result.confirmed:
            return csi_pb2.ValidateVolumeCapabilitiesResponse()

        return csi_pb2.ValidateVolumeCapabilitiesResponse(
            confirmed=csi_pb2.ValidateVolumeCapabilitiesResponse.Confirmed(
                volume_context=result.volume_context,
                volume_capabilities=request.volume_capabilities,
                parameters=result.parameters,
            ),
        )

    async def ControllerExpandVolume(self, request, context):
        result = await self._run(
            self.controller.controller_expand_volume,
            context,
            ControllerExpandVolumeRequest(
                volume_id=request.volume_id,
                capacity_range=_capacity_range(request),
            ),
        )
        return csi_pb2.ControllerExpandVolumeResponse(
            capacity_bytes=result.capacity_bytes,
            node_expansion_required=result.node_expansion_required,
        )

    async def ControllerGetCapabilities(self, request, context):
        capabilities = [
            csi_pb2.ControllerServiceCapability(
                rpc=csi_pb2.ControllerServiceCapability.RPC(type=value),
            )
            for value in self.controller.controller_capabilities()
        ]
        return csi_pb2.ControllerGetCapabilitiesResponse(
            capabilities=capabilities,
        )

    # ------------------------------------------------------------------
    # Snapshots

    async def CreateSnapshot(self, request, context):
        result = await self._run(
            self.controller.create_snapshot,
            context,
            CreateSnapshotRequest(
                source_volume_id=request.source_volume_id,
                name=request.name,
            ),
        )
        return csi_pb2.CreateSnapshotResponse(
            snapshot=_snapshot_message(result),
        )

    async def DeleteSnapshot(self, request, context):
        await self._run(
            self.controller.delete_snapshot,
            context,
            DeleteSnapshotRequest(snapshot_id=request.snapshot_id),
        )
        return csi_pb2.DeleteSnapshotResponse()
