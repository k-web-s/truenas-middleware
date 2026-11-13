"""CSI identity service."""

from .model import DRIVER_NAME, VENDOR_VERSION


class Identity:
    def plugin_info(self):
        return {
            'name': DRIVER_NAME,
            'vendor_version': VENDOR_VERSION,
        }

    def plugin_capabilities(self):
        return {
            'controller_service': True,
            'volume_expansion': 'ONLINE',
        }

    def probe(self):
        return {'ready': True}
