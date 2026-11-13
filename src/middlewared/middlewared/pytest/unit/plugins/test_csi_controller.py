import asyncio

import pytest

from middlewared.csi import controller as controller_module
from middlewared.csi.controller import Controller
from middlewared.csi.errors import (
    AlreadyExists,
    InvalidArgument,
    InvalidVolumeID,
    NotFound,
    Unavailable,
    UnsafeVolumeID,
)
from middlewared.csi.ids import (
    dataset_from_req_name,
    decode_volume_context,
)
from middlewared.csi.locks import VolumeLocks
from middlewared.csi.model import (
    CONFIG_SELECTOR,
    NAS_SELECTOR,
    AccessMode,
    CapacityRange,
    ControllerExpandVolumeRequest,
    CreateVolumeRequest,
    DeleteVolumeRequest,
    ValidateVolumeCapabilitiesRequest,
    VolumeCapability,
)

from csi_test_support import FakeBackend, make_config


GIB = 1 << 30

MOUNT_SINGLE = VolumeCapability(
    is_mount=True, access_mode=AccessMode.SINGLE_NODE_WRITER,
)
MOUNT_MULTI = VolumeCapability(
    is_mount=True, access_mode=AccessMode.MULTI_NODE_MULTI_WRITER,
)
BLOCK = VolumeCapability(
    is_block=True, access_mode=AccessMode.SINGLE_NODE_WRITER,
)


def run(coro):
    return asyncio.run(coro)


def build_controller(config=None, backend=None):
    backend = backend or FakeBackend()
    controller = Controller(
        config or make_config(), backend, VolumeLocks(),
    )
    return controller, backend


def create_request(name='pvc-1', capabilities=(MOUNT_SINGLE,), capacity=GIB,
                   parameters=None):
    capacity_range = None
    if capacity is not None:
        capacity_range = CapacityRange(capacity, capacity)
    return CreateVolumeRequest(
        name=name,
        capacity_range=capacity_range,
        volume_capabilities=tuple(capabilities),
        parameters=dict(parameters or {}),
    )


def expected_dataset(root='tank/csi', name='pvc-1'):
    return f'{root}/{dataset_from_req_name(name)}'


def test_create_filesystem_volume(monkeypatch):
    permissions = []
    monkeypatch.setattr(
        controller_module, 'set_world_writable',
        lambda path: permissions.append(path),
    )
    controller, backend = build_controller()

    result = run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
    )))

    dataset = expected_dataset()
    assert result.volume_id == f'default:{dataset}'
    assert result.capacity_bytes == GIB
    assert backend.dataset.datasets[dataset].type == 'FILESYSTEM'
    assert backend.dataset.datasets[dataset].comments == 'pvc-1'
    assert backend.dataset.created[0]['refquota'] == GIB
    assert backend.dataset.created[0]['refreservation'] == GIB
    assert permissions == [f'/mnt/{dataset}']

    assert backend.nfs.created == [{
        'comment': 'pvc-1',
        'path': f'/mnt/{dataset}',
        'hosts': ('client.example.com',),
        'networks': ('10.0.0.0/8',),
    }]
    assert decode_volume_context(result.volume_context['b64']) == {
        'nfs': {'address': f'nas.example.com:/mnt/{dataset}'},
    }


def test_create_sparse_filesystem_volume(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()

    run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
        parameters={CONFIG_SELECTOR: 'sparse'},
    )))

    assert backend.dataset.created[0]['refreservation'] is None


def test_create_block_volume():
    controller, backend = build_controller()

    result = run(controller.create_volume(create_request(
        capabilities=(BLOCK,),
    )))

    dataset = expected_dataset()
    target_name = dataset_from_req_name('pvc-1')
    assert backend.dataset.datasets[dataset].type == 'VOLUME'
    assert backend.dataset.datasets[dataset].volsize == GIB
    assert backend.dataset.created[0]['sparse'] is False
    assert backend.dataset.created[0]['volblocksize'] == '16K'

    extent = backend.iscsi.extents[target_name]
    assert extent.disk == f'zvol/{dataset}'
    assert backend.iscsi.extent_created['comment'] == 'pvc-1'
    assert backend.iscsi.extent_created['pblocksize'] is False
    assert len(backend.iscsi.extent_created['serial']) == 14
    int(backend.iscsi.extent_created['serial'], 16)

    auth = next(iter(backend.iscsi.auths.values()))
    assert auth.tag == auth.id
    assert auth.user == target_name
    assert len(auth.secret) == 16

    target = backend.iscsi.targets[target_name]
    assert target.groups[0].portal == 1
    assert target.groups[0].authmethod == 'CHAP'
    assert target.groups[0].auth == auth.id
    assert (target.id, extent.id) in backend.iscsi.associations

    assert decode_volume_context(result.volume_context['b64']) == {
        'iscsi': {
            'portal': 'nas.example.com:3260',
            'target': f'iqn.2005-10.org.freenas.ctl:{target_name}',
            'inAuth': {
                'username': target_name,
                'password': auth.secret,
            },
        },
    }


def test_create_volume_without_capacity_range(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()

    result = run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,), capacity=None,
    )))

    assert result.capacity_bytes == GIB
    assert backend.dataset.created[0]['refquota'] == GIB


def test_create_volume_with_required_only(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    request = CreateVolumeRequest(
        name='pvc-1',
        capacity_range=CapacityRange(required_bytes=2 * GIB, limit_bytes=0),
        volume_capabilities=(MOUNT_MULTI,),
        parameters={},
    )

    result = run(controller.create_volume(request))

    assert result.capacity_bytes == 2 * GIB
    assert backend.dataset.created[0]['refquota'] == 2 * GIB


def test_create_volume_is_idempotent(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()

    first = run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
    )))
    second = run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
    )))

    assert first.volume_id == second.volume_id
    assert first.volume_context == second.volume_context
    dataset = expected_dataset()
    assert list(backend.dataset.datasets) == [dataset]
    assert len(backend.nfs.shares) == 1
    assert len(backend.iscsi.targets) == 0


def test_create_volume_changed_capacity(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()

    run(controller.create_volume(create_request()))

    with pytest.raises(AlreadyExists, match='capacity requirements changed'):
        run(controller.create_volume(create_request(capacity=2 * GIB)))


def test_create_volume_hash_collision(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset()

    async def seed():
        await backend.dataset.create(
            name=dataset,
            kind='FILESYSTEM',
            comments='another request',
            refquota=GIB,
        )

    run(seed())

    with pytest.raises(Unavailable, match='hash collision'):
        run(controller.create_volume(create_request()))


def test_create_volume_invalid_arguments():
    controller, _ = build_controller()

    with pytest.raises(InvalidArgument, match='No name specified'):
        run(controller.create_volume(create_request(name='')))

    with pytest.raises(InvalidArgument, match='No VolumeCapabilities'):
        run(controller.create_volume(create_request(capabilities=())))

    with pytest.raises(InvalidArgument, match='Invalid VolumeCapabilities'):
        run(controller.create_volume(create_request(
            capabilities=(BLOCK, MOUNT_MULTI),
        )))


def test_create_volume_unknown_configuration():
    controller, _ = build_controller()

    with pytest.raises(Unavailable, match='No configuration found'):
        run(controller.create_volume(create_request(
            parameters={CONFIG_SELECTOR: 'other'},
        )))


def test_create_volume_nas_selector_sets_volume_id_prefix(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()

    result = run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
        parameters={NAS_SELECTOR: 'remote-nas'},
    )))

    dataset = expected_dataset()
    assert result.volume_id == f'remote-nas:{dataset}'
    assert backend.dataset.datasets[dataset].type == 'FILESYSTEM'
    assert backend.nfs.shares[0].comment == 'pvc-1'


def test_create_volume_nas_selector_with_colon_is_rejected():
    controller, backend = build_controller()

    with pytest.raises(InvalidArgument, match='NAS selector'):
        run(controller.create_volume(create_request(
            parameters={NAS_SELECTOR: 'bad:name'},
        )))

    assert backend.dataset.created == []


def test_create_block_without_iscsi_configuration():
    raw = {
        'schemaVersion': 1,
        'configuration': {
            'configurations': {
                'default': {
                    'dataset': 'tank/csi',
                    'deletePolicy': 'delete',
                },
            },
        },
    }
    from middlewared.csi.config import parse_config
    controller, _ = build_controller(config=parse_config(raw))

    with pytest.raises(Unavailable, match='cannot provision iscsi'):
        run(controller.create_volume(create_request(capabilities=(BLOCK,))))


def test_filesystem_multi_node_capability_is_allowed(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()

    run(controller.create_volume(create_request(capabilities=(MOUNT_MULTI,))))

    assert list(backend.dataset.datasets) == [expected_dataset()]


def test_delete_filesystem_volume(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset()

    run(controller.create_volume(create_request(capabilities=(MOUNT_MULTI,))))
    run(controller.delete_volume(DeleteVolumeRequest(
        volume_id=f'default:{dataset}',
    )))

    assert dataset not in backend.dataset.datasets
    assert backend.nfs.shares == []
    assert backend.dataset.deleted == [(dataset, True)]


def test_delete_block_volume():
    controller, backend = build_controller()
    dataset = expected_dataset()
    run(controller.create_volume(create_request(capabilities=(BLOCK,))))

    run(controller.delete_volume(DeleteVolumeRequest(
        volume_id=f'default:{dataset}',
    )))

    assert dataset not in backend.dataset.datasets
    assert backend.iscsi.extents == {}
    assert backend.iscsi.targets == {}
    assert backend.iscsi.auths == {}
    assert backend.iscsi.associations == set()
    assert ('target', 1) in backend.iscsi.deleted
    assert ('auth', 1) in backend.iscsi.deleted
    assert ('extent', 1) in backend.iscsi.deleted
    assert backend.dataset.deleted == [(dataset, True)]


def test_delete_retain_policy(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset(root='tank/kept')
    run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
        parameters={CONFIG_SELECTOR: 'retained'},
    )))

    run(controller.delete_volume(DeleteVolumeRequest(
        volume_id=f'default:{dataset}',
    )))

    assert dataset in backend.dataset.datasets
    assert backend.nfs.shares == []
    assert backend.dataset.deleted == []
    comments = backend.dataset.datasets[dataset].comments
    assert comments.startswith('pvc-1 [RETAINED=')
    assert comments.endswith(']')


def test_delete_retain_policy_does_not_duplicate_marker(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset(root='tank/kept')
    run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
        parameters={CONFIG_SELECTOR: 'retained'},
    )))
    run(controller.delete_volume(DeleteVolumeRequest(
        volume_id=f'default:{dataset}',
    )))
    run(controller.delete_volume(DeleteVolumeRequest(
        volume_id=f'default:{dataset}',
    )))

    assert backend.dataset.datasets[dataset].comments.count('RETAINED') == 1


def test_delete_malformed_or_unknown_is_idempotent():
    controller, backend = build_controller()

    run(controller.delete_volume(DeleteVolumeRequest(volume_id='no-colon')))
    run(controller.delete_volume(DeleteVolumeRequest(volume_id='other:tank/csi/x')))
    run(controller.delete_volume(DeleteVolumeRequest(
        volume_id=f'default:{"tank/csi/missing"}',
    )))

    assert backend.dataset.deleted == []


def test_foreign_volume_id_prefix_is_ignored(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset()
    run(controller.create_volume(create_request(capabilities=(MOUNT_MULTI,))))
    foreign = f'old-nas-name:{dataset}'

    result = run(controller.validate_volume_capabilities(
        ValidateVolumeCapabilitiesRequest(
            volume_id=foreign,
            volume_capabilities=(MOUNT_MULTI,),
            volume_context={},
            parameters={},
        ),
    ))
    assert result.confirmed is True

    result = run(controller.controller_expand_volume(
        ControllerExpandVolumeRequest(
            volume_id=foreign,
            capacity_range=CapacityRange(2 * GIB, 2 * GIB),
        ),
    ))
    assert result.capacity_bytes == 2 * GIB

    run(controller.delete_volume(DeleteVolumeRequest(volume_id=foreign)))
    assert dataset not in backend.dataset.datasets


def test_delete_unsafe_volume_id():
    controller, backend = build_controller()

    with pytest.raises(UnsafeVolumeID):
        run(controller.delete_volume(DeleteVolumeRequest(
            volume_id='default:tank/other/abc',
        )))
    with pytest.raises(UnsafeVolumeID):
        run(controller.delete_volume(DeleteVolumeRequest(
            volume_id='default:tank/csi',
        )))

    assert backend.dataset.deleted == []


def test_validate_volume_capabilities(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, _ = build_controller()
    dataset = expected_dataset()

    run(controller.create_volume(create_request(capabilities=(MOUNT_MULTI,))))

    result = run(controller.validate_volume_capabilities(
        ValidateVolumeCapabilitiesRequest(
            volume_id=f'default:{dataset}',
            volume_capabilities=(MOUNT_SINGLE,),
            volume_context={'k': 'v'},
            parameters={'p': 'q'},
        ),
    ))
    assert result.confirmed is True
    assert result.volume_context == {'k': 'v'}
    assert result.capabilities == [MOUNT_SINGLE]
    assert result.parameters == {'p': 'q'}

    result = run(controller.validate_volume_capabilities(
        ValidateVolumeCapabilitiesRequest(
            volume_id=f'default:{dataset}',
            volume_capabilities=(MOUNT_MULTI,),
            volume_context={},
            parameters={},
        ),
    ))
    assert result.confirmed is True

    result = run(controller.validate_volume_capabilities(
        ValidateVolumeCapabilitiesRequest(
            volume_id=f'default:{dataset}',
            volume_capabilities=(BLOCK,),
            volume_context={},
            parameters={},
        ),
    ))
    assert result.confirmed is False


def test_validate_block_volume_with_mount_capability():
    controller, _ = build_controller()
    dataset = expected_dataset()
    run(controller.create_volume(create_request(capabilities=(BLOCK,))))

    result = run(controller.validate_volume_capabilities(
        ValidateVolumeCapabilitiesRequest(
            volume_id=f'default:{dataset}',
            volume_capabilities=(BLOCK,),
            volume_context={},
            parameters={},
        ),
    ))
    assert result.confirmed is True

    result = run(controller.validate_volume_capabilities(
        ValidateVolumeCapabilitiesRequest(
            volume_id=f'default:{dataset}',
            volume_capabilities=(MOUNT_MULTI,),
            volume_context={},
            parameters={},
        ),
    ))
    assert result.confirmed is False


def test_validate_errors():
    controller, _ = build_controller()

    with pytest.raises(InvalidArgument, match='No VolumeCapabilities'):
        run(controller.validate_volume_capabilities(
            ValidateVolumeCapabilitiesRequest(
                volume_id='default:tank/csi/x',
                volume_capabilities=(),
                volume_context={},
                parameters={},
            ),
        ))

    with pytest.raises(InvalidVolumeID):
        run(controller.validate_volume_capabilities(
            ValidateVolumeCapabilitiesRequest(
                volume_id='broken',
                volume_capabilities=(MOUNT_SINGLE,),
                volume_context={},
                parameters={},
            ),
        ))

    with pytest.raises(UnsafeVolumeID):
        run(controller.validate_volume_capabilities(
            ValidateVolumeCapabilitiesRequest(
                volume_id='default:tank/other/x',
                volume_capabilities=(MOUNT_SINGLE,),
                volume_context={},
                parameters={},
            ),
        ))

    with pytest.raises(NotFound, match='Volume does not exist'):
        run(controller.validate_volume_capabilities(
            ValidateVolumeCapabilitiesRequest(
                volume_id='default:tank/csi/missing',
                volume_capabilities=(MOUNT_SINGLE,),
                volume_context={},
                parameters={},
            ),
        ))


def test_expand_block_volume():
    controller, backend = build_controller()
    dataset = expected_dataset()
    run(controller.create_volume(create_request(capabilities=(BLOCK,))))

    result = run(controller.controller_expand_volume(
        ControllerExpandVolumeRequest(
            volume_id=f'default:{dataset}',
            capacity_range=CapacityRange(2 * GIB, 2 * GIB),
        ),
    ))

    assert result.capacity_bytes == 2 * GIB
    assert result.node_expansion_required is True
    assert backend.dataset.updated == [(dataset, {'volsize': 2 * GIB})]
    assert backend.dataset.datasets[dataset].volsize == 2 * GIB


def test_expand_filesystem_volume(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset()
    run(controller.create_volume(create_request(capabilities=(MOUNT_MULTI,))))

    result = run(controller.controller_expand_volume(
        ControllerExpandVolumeRequest(
            volume_id=f'default:{dataset}',
            capacity_range=CapacityRange(2 * GIB, 2 * GIB),
        ),
    ))

    assert result.capacity_bytes == 2 * GIB
    assert result.node_expansion_required is False
    assert backend.dataset.updated == [(
        dataset, {'refquota': 2 * GIB, 'refreservation': 2 * GIB},
    )]


def test_expand_sparse_filesystem_volume(monkeypatch):
    monkeypatch.setattr(controller_module, 'set_world_writable', lambda path: None)
    controller, backend = build_controller()
    dataset = expected_dataset(root='tank/sparse')
    run(controller.create_volume(create_request(
        capabilities=(MOUNT_MULTI,),
        parameters={CONFIG_SELECTOR: 'sparse'},
    )))

    run(controller.controller_expand_volume(
        ControllerExpandVolumeRequest(
            volume_id=f'default:{dataset}',
            capacity_range=CapacityRange(2 * GIB, 2 * GIB),
        ),
    ))

    assert backend.dataset.updated == [(dataset, {'refquota': 2 * GIB})]


def test_expand_errors():
    controller, _ = build_controller()

    with pytest.raises(InvalidArgument, match='No VolumeId'):
        run(controller.controller_expand_volume(
            ControllerExpandVolumeRequest(
                volume_id='',
                capacity_range=CapacityRange(GIB, GIB),
            ),
        ))

    with pytest.raises(InvalidArgument, match='No CapacityRange'):
        run(controller.controller_expand_volume(
            ControllerExpandVolumeRequest(
                volume_id='default:tank/csi/x',
                capacity_range=None,
            ),
        ))

    with pytest.raises(NotFound, match='Volume does not exist'):
        run(controller.controller_expand_volume(
            ControllerExpandVolumeRequest(
                volume_id='default:tank/csi/missing',
                capacity_range=CapacityRange(GIB, GIB),
            ),
        ))


def test_controller_capabilities():
    controller, _ = build_controller()
    assert controller.controller_capabilities() == (1, 9, 13)
