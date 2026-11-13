"""API key authentication for the embedded CSI gRPC server."""

import logging

import grpc


logger = logging.getLogger(__name__)

BEARER_SCHEME = 'bearer'


async def default_authenticate_api_key(key):
    from middlewared.plugins.api_key import ApiKeyService

    try:
        return await ApiKeyService.instance.authenticate(key) is not None
    except Exception:
        logger.exception('Failed to verify CSI API key')
        return False


def _unauthenticated_handler():
    async def abort(request, context):
        await context.abort(
            grpc.StatusCode.UNAUTHENTICATED, 'Invalid API key',
        )

    return grpc.unary_unary_rpc_method_handler(abort)


class APIKeyAuthInterceptor(grpc.aio.ServerInterceptor):
    """Require the REST API key on every incoming gRPC request.

    The key is sent as ``authorization: Bearer <id>-<secret>`` metadata,
    mirroring the REST API.
    """

    def __init__(self, authenticate_api_key=None):
        self._authenticate_api_key = (
            authenticate_api_key or default_authenticate_api_key
        )

    async def intercept_service(self, continuation, handler_call_details):
        metadata = dict(handler_call_details.invocation_metadata)
        value = metadata.get('authorization', '')
        parts = value.split(None, 1)

        if len(parts) != 2 or parts[0].lower() != BEARER_SCHEME:
            return _unauthenticated_handler()

        key = parts[1].strip()
        if not key or not await self._authenticate_api_key(key):
            return _unauthenticated_handler()

        return await continuation(handler_call_details)
