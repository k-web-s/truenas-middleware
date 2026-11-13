"""Adapters around the local TrueNAS services.

These are the only places that touch middleware plugin classes.  They use the
service instances directly and never route calls through middleware.call().
"""

import asyncio
import logging

from ..errors import Unavailable
from ..model import DatasetInfo


logger = logging.getLogger(__name__)


def _parsed(prop):
    if not isinstance(prop, dict):
        return None
    for key in ('parsed', 'rawvalue', 'value'):
        value = prop.get(key)
        if value is None:
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            continue
    return None


class DatasetBackend:
    async def get(self, dataset):
        from middlewared.plugins.pool import PoolDatasetService
        from middlewared.service_exception import MatchNotFound

        try:
            data = await asyncio.to_thread(
                PoolDatasetService.instance.query,
                [['id', '=', dataset]],
                {
                    'get': True,
                    'extra': {'properties': ['comments', 'volsize', 'refquota']},
                },
            )
        except MatchNotFound:
            return None
        except Exception as error:
            raise Unavailable(f'failed querying dataset {dataset!r}: {error}')

        comments = data.get('comments')
        if isinstance(comments, dict):
            comments = comments.get('rawvalue', comments.get('value', ''))
        if not isinstance(comments, str):
            comments = ''

        return DatasetInfo(
            id=data['id'],
            type=data['type'],
            comments=comments,
            volsize=_parsed(data.get('volsize')),
            refquota=_parsed(data.get('refquota')),
        )

    async def create(self, *, name, kind, comments, volsize=None, sparse=None,
                     volblocksize=None, refquota=None, refreservation=None):
        from middlewared.plugins.pool import PoolDatasetService

        # ``do_create`` is normally called through middleware, where the
        # schema fills in these defaults.  Direct calls must provide them.
        data = {
            'name': name,
            'type': kind,
            'comments': comments,
            'share_type': 'GENERIC',
            'encryption': False,
            'inherit_encryption': True,
            'encryption_options': {},
        }
        if kind == 'VOLUME':
            data['volsize'] = int(volsize)
            data['sparse'] = bool(sparse)
            if volblocksize:
                data['volblocksize'] = volblocksize
        else:
            if refquota is not None and refquota > 0:
                data['refquota'] = int(refquota)
            if refreservation is not None and refreservation > 0:
                data['refreservation'] = int(refreservation)

        try:
            return await PoolDatasetService.instance.do_create(None, data)
        except Exception as error:
            raise Unavailable(f'failed creating dataset {name!r}: {error}')

    async def update(self, dataset, data):
        from middlewared.plugins.pool import PoolDatasetService

        try:
            return await PoolDatasetService.instance.do_update(dataset, dict(data))
        except Exception as error:
            raise Unavailable(f'failed updating dataset {dataset!r}: {error}')

    async def delete(self, dataset, recursive=True):
        from middlewared.plugins.pool import PoolDatasetService

        try:
            return await PoolDatasetService.instance.do_delete(
                dataset,
                {'recursive': bool(recursive), 'force': False},
            )
        except Exception as error:
            raise Unavailable(f'failed deleting dataset {dataset!r}: {error}')
