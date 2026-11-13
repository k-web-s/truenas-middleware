"""Embedded CSI controller plugin."""

import logging

from middlewared.service import Service, accepts

from middlewared.csi.server import CSIServer


logger = logging.getLogger(__name__)


class CSIService(Service):
    instance: 'CSIService'

    class Config:
        namespace = 'csi'

    def __init__(self, middleware):
        super().__init__(middleware)
        self.csi_server = CSIServer()

    @accepts()
    async def status(self):
        """Return the state of the embedded CSI controller listener."""
        return self.csi_server.status()

    @accepts()
    async def reload(self):
        """Reload the CSI configuration and restart the listener."""
        await self.csi_server.reload()
        return self.csi_server.status()

    async def terminate(self):
        await self.csi_server.stop()


async def setup(middleware):
    service = middleware.get_service('csi')
    await service.csi_server.start()
