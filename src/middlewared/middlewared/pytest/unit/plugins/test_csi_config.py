import textwrap

import pytest

from middlewared.csi.config import (
    ConfigError,
    DEFAULT_CONFIG_PATH,
    load_config,
    parse_config,
    resolve_config_path,
)
from middlewared.csi.model import DEFAULT_LISTEN


def base_raw():
    return {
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


def test_defaults():
    config = parse_config(base_raw(), '/tmp/controller.yml')
    assert config.path == '/tmp/controller.yml'
    assert DEFAULT_LISTEN == 'unix:/var/run/middlewared-csi.sock'
    assert config.server.listen == DEFAULT_LISTEN
    volume = config.configuration.configuration('default')
    assert volume.dataset == 'tank/csi'
    assert volume.delete_policy == 'delete'
    assert volume.sparse is False
    assert volume.nfs is None
    assert volume.iscsi is None
    assert config.configuration.configuration_for_dataset(
        'tank/csi/abc'
    ) is volume
    assert config.configuration.configuration_for_dataset('tank/other') is None
    assert config.summary() == {
        'configurations': {
            'default': {
                'dataset': 'tank/csi',
                'deletePolicy': 'delete',
                'sparse': False,
                'nfs': False,
                'iscsi': False,
            },
        },
    }


def test_global_nfs_and_iscsi_inheritance():
    raw = base_raw()
    configuration = raw['configuration']
    configuration['nfs'] = {
        'server': 'nas.example.com',
        'allowedhosts': ['a'],
        'allowednetworks': ['10.0.0.0/8'],
    }
    configuration['iscsi'] = {
        'portal': 'nas.example.com:3260', 'portalid': 1,
    }
    config = parse_config(raw)
    volume = config.configuration.configuration('default')
    assert volume.nfs.server == 'nas.example.com'
    assert volume.nfs.allowedhosts == ('a',)
    assert volume.iscsi.portalid == 1


def test_configuration_override():
    raw = base_raw()
    raw['configuration']['nfs'] = {
        'server': 'global.example.com',
    }
    raw['configuration']['configurations']['default']['nfs'] = {
        'server': 'override.example.com',
        'allowedhosts': [],
    }
    config = parse_config(raw)
    volume = config.configuration.configuration('default')
    assert volume.nfs.server == 'override.example.com'


def write_config(tmp_path, text):
    path = tmp_path / 'controller.yml'
    path.write_text(textwrap.dedent(text))
    return str(path)


def test_load_config(tmp_path):
    path = write_config(tmp_path, """\
        schemaVersion: 1
        configuration:
          configurations:
            default:
              dataset: tank/csi
              deletePolicy: retain
        """)
    config = load_config(path)
    assert config.path == path
    assert config.configuration.configuration(
        'default'
    ).delete_policy == 'retain'


def test_env_override(tmp_path, monkeypatch):
    path = write_config(tmp_path, """\
        schemaVersion: 1
        configuration:
          configurations:
            default:
              dataset: tank/csi
              deletePolicy: delete
        """)
    monkeypatch.setenv('TRUENAS_CSI_CONFIG', path)
    assert resolve_config_path() == path
    assert load_config().path == path
    assert resolve_config_path('/other') == '/other'


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError, match='not found'):
        load_config(str(tmp_path / 'missing.yml'))


def test_relative_path_rejected():
    with pytest.raises(ConfigError, match='absolute'):
        load_config('relative.yml')


def test_empty_file(tmp_path):
    path = write_config(tmp_path, '')
    with pytest.raises(ConfigError, match='empty'):
        load_config(path)


@pytest.mark.parametrize('raw,fragment', [
    ({}, 'schemaVersion is required'),
    ({'schemaVersion': 2, 'configuration': {}}, 'schemaVersion must be 1'),
    ({'schemaVersion': 1}, 'configuration is required'),
    (
        {'schemaVersion': 1, 'configuration': {}},
        'configuration.configurations is required',
    ),
    ({'schemaVersion': 1, 'apiurl': 'http://nas'}, 'unsupported key'),
])
def test_envelope_validation(raw, fragment):
    with pytest.raises(ConfigError, match=fragment):
        parse_config(raw)


def test_legacy_top_level_nas_map():
    with pytest.raises(ConfigError, match="'nas' is no longer supported"):
        parse_config({
            'schemaVersion': 1,
            'nas': {
                'default': {
                    'configurations': {
                        'default': {
                            'dataset': 'tank/csi',
                            'deletePolicy': 'delete',
                        },
                    },
                },
            },
        })


def test_unknown_server_key():
    raw = base_raw()
    raw['server'] = {'listen': '127.0.0.1:50051', 'apikey': 'x'}
    with pytest.raises(ConfigError, match='server contains unsupported'):
        parse_config(raw)


def test_unknown_configuration_key():
    raw = base_raw()
    raw['configuration']['apiurl'] = 'http://nas'
    with pytest.raises(
        ConfigError, match='configuration contains unsupported',
    ):
        parse_config(raw)


def test_unknown_volume_configuration_key():
    raw = base_raw()
    raw['configuration']['configurations']['default']['foo'] = 'bar'
    with pytest.raises(ConfigError, match='unsupported key'):
        parse_config(raw)


def test_delete_policy_required():
    raw = base_raw()
    del raw['configuration']['configurations']['default']['deletePolicy']
    with pytest.raises(ConfigError, match='deletePolicy is required'):
        parse_config(raw)


def test_delete_policy_invalid():
    raw = base_raw()
    raw['configuration']['configurations']['default']['deletePolicy'] = 'keep'
    with pytest.raises(ConfigError, match='deletePolicy must be one of'):
        parse_config(raw)


def test_dataset_required_and_safe():
    raw = base_raw()
    configuration = raw['configuration']['configurations']['default']
    del configuration['dataset']
    with pytest.raises(ConfigError, match='dataset is required'):
        parse_config(raw)

    raw = base_raw()
    raw['configuration']['configurations']['default']['dataset'] = '/tank/csi'
    with pytest.raises(ConfigError, match='not a safe ZFS dataset path'):
        parse_config(raw)


def test_duplicate_dataset_roots():
    raw = base_raw()
    raw['configuration']['configurations']['other'] = {
        'dataset': 'tank/csi',
        'deletePolicy': 'delete',
    }
    with pytest.raises(ConfigError, match='duplicates'):
        parse_config(raw)


def test_empty_configurations():
    raw = base_raw()
    raw['configuration']['configurations'] = {}
    with pytest.raises(ConfigError, match='must not be empty'):
        parse_config(raw)


@pytest.mark.parametrize('listen', [
    '50051',
    '127.0.0.1:',
    '127.0.0.1:notaport',
    '127.0.0.1:70000',
    '::1:50051',
    '[::1]',
    'unix:',
    'unix:relative/socket',
    'unix://relative/socket',
    'unix:/var/run/bad socket',
    'unix:/var/run/directory/',
    'unix:/var/run/' + 'x' * 120,
])
def test_invalid_listen(listen):
    raw = base_raw()
    raw['server'] = {'listen': listen}
    with pytest.raises(ConfigError, match='server.listen'):
        parse_config(raw)


@pytest.mark.parametrize('listen,expected', [
    ('0.0.0.0:50051', '0.0.0.0:50051'),
    ('[::]:50051', '[::]:50051'),
    ('127.0.0.1:0', '127.0.0.1:0'),
    (
        'unix:/var/run/truenas-csi.sock',
        'unix:/var/run/truenas-csi.sock',
    ),
    (
        'unix:///var/run/truenas-csi.sock',
        'unix:/var/run/truenas-csi.sock',
    ),
    (
        '/var/run/truenas-csi.sock',
        'unix:/var/run/truenas-csi.sock',
    ),
])
def test_valid_listen_variants(listen, expected):
    raw = base_raw()
    raw['server'] = {'listen': listen}
    assert parse_config(raw).server.listen == expected


def test_server_block_is_optional():
    raw = base_raw()
    assert parse_config(raw).server.listen == DEFAULT_LISTEN

    raw['server'] = {}
    assert parse_config(raw).server.listen == DEFAULT_LISTEN

    raw['server'] = None
    assert parse_config(raw).server.listen == DEFAULT_LISTEN


def test_server_enabled_is_unsupported():
    raw = base_raw()
    raw['server'] = {'enabled': False}
    with pytest.raises(ConfigError, match='server contains unsupported'):
        parse_config(raw)


@pytest.mark.parametrize('portalid', [0, -1, '1', True])
def test_invalid_portalid(portalid):
    raw = base_raw()
    raw['configuration']['iscsi'] = {
        'portal': 'nas:3260',
        'portalid': portalid,
    }
    with pytest.raises(ConfigError, match='portalid'):
        parse_config(raw)


def test_invalid_volblocksize():
    raw = base_raw()
    raw['configuration']['iscsi'] = {
        'portal': 'nas:3260',
        'portalid': 1,
        'volblocksize': '3K',
    }
    with pytest.raises(ConfigError, match='volblocksize must be one of'):
        parse_config(raw)


def test_nfs_server_validation():
    raw = base_raw()
    raw['configuration']['nfs'] = {'server': 'nas/path'}
    with pytest.raises(ConfigError, match='host name or address'):
        parse_config(raw)


def test_duplicate_yaml_keys(tmp_path):
    path = write_config(tmp_path, """\
        schemaVersion: 1
        configuration:
          configurations:
            default:
              dataset: tank/csi
              deletePolicy: delete
              deletePolicy: retain
        """)
    with pytest.raises(ConfigError, match='duplicate key'):
        load_config(path)
