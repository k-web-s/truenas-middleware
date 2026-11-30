# Embedded CSI controller

This package runs the controller half of
[`truenas-csi`](https://github.com/dravanet/truenas-csi) inside middlewared.
It exposes the CSI `Identity` and `Controller` services on a local Unix socket
(plaintext TCP is also supported).  nginx routes the `/csi.v1.` paths on the
UI ports to this socket.  The node half remains the Go DaemonSet.

The port keeps the Go driver's on-disk layout:

- driver name `truenas-csi.dravanet.net`
- volume ids `<dataset>` (the Go controller adds its NAS routing prefix)
- snapshot ids `<dataset>@<z-base-32(sha1(snapshot-name))>`
- dataset names `<root>/<z-base-32(sha1(request-name))>`
- base64 volume contexts under the `b64` key
- the same StorageClass selector parameters

## Configuration

The default path is `/data/truenas-csi/controller.yml`.  Set
`TRUENAS_CSI_CONFIG` to an absolute path to use another file.  The controller
is enabled by the presence of this file.  A missing file leaves the listener
disabled; an invalid file leaves it in the error state.  Middleware startup
continues in both cases and `csi.reload` can recover once the file is fixed.

See `controller.yml.example` for a complete example.  The schema is strict:
unknown keys, duplicate YAML keys and the legacy top-level `nas` map are
rejected.  This controller only manages the local NAS, so `configuration` is a
single block rather than a map of NAS names.

```yaml
schemaVersion: 1

# Production: omit `server` and use the default listener that nginx fronts.
# Development only:
# server:
#   listen: 127.0.0.1:50051

configuration:
  nfs:
    server: truenas.example.com
    allowedhosts: []
    allowednetworks: [10.0.0.0/8]
  iscsi:
    portal: truenas.example.com:3260
    portalid: 1
    volblocksize: 16K
  configurations:
    default:
      dataset: tank/csi
      deletePolicy: delete
```

`server` is optional and has no `enabled` switch.  Production should not set
it: the default is `unix:/var/run/middlewared-csi.sock`, which nginx routes
`/csi.v1.` to.  For development, `server.listen` can override the address and
accepts `host:port`, `unix:/absolute/path`, or a bare absolute path (stored as
`unix:/absolute/path`).  Unix sockets are made group-writable by the nginx
group (`www` on FreeBSD, `www-data` on Linux).  If you change the path, update
the `/csi.v1.` `grpc_pass` location in the nginx template too.

`configuration.nfs` and `configuration.iscsi` are inherited by every nested
volume configuration.  A configuration may override either block.
`deletePolicy` is mandatory for every configuration and is either `delete` or
`retain`.

The legacy `truenas-csi.dravanet.net/nas` StorageClass parameter is accepted
but ignored here.  The Go controller uses it to select the proxy backend and
adds that NAS name as the volume/snapshot id prefix.  This controller only
sees the dataset part; the dataset selects the configuration.  A client that
talks to this controller directly must therefore use plain dataset ids.

## Authentication

All gRPC methods require the same API key as the REST API.  Send it as gRPC
metadata:

```text
authorization: Bearer <id>-<secret>
```

nginx passes this header through to the embedded controller.  The Go
`truenas-csi` proxy reads the key from the NAS `apikey` setting and adds the
metadata to every controller call.

## Snapshots

The controller advertises `CREATE_DELETE_SNAPSHOT`.  `CreateSnapshot` takes
a local ZFS snapshot of a volume and returns an id in the form
`<dataset>@<snapshot-name>`.  The snapshot name is the same 32-character
SHA1/z-base-32 value used for datasets, so a CSI request name always maps to
the same snapshot.  The Go controller adds the NAS routing prefix to the
client-visible id and strips it again before forwarding snapshot requests.

`DeleteSnapshot` only deletes snapshots whose names have that generated
format.  Malformed ids and missing snapshots are treated as already deleted,
which is required for CSI idempotency.  Manually created snapshots are left
untouched.  If a snapshot has dependent clones, deletion fails with
`FAILED_PRECONDITION`.

`CreateVolume` supports `volume_content_source.snapshot` and restores by
cloning the ZFS snapshot.  The target volume must be in the same ZFS pool as
the snapshot, the requested capacity must not be smaller than the source
volume/snapshot size, and the resulting volume is a dependent clone until it
is deleted.  Deleting a source volume or snapshot while a clone exists also
fails with `FAILED_PRECONDITION`.  Creating a volume from another volume
(`CLONE_VOLUME`) is not advertised or supported.

`ListSnapshots` and `GetSnapshot` are not implemented and their capabilities
are not advertised.

## Middleware methods

Only two methods are exposed:

- `csi.status` returns the listener state (`disabled` when the configuration
  file is missing, `error` when it is invalid, `running` or `stopped`), the
  configuration path and a secret-free summary of the loaded configuration.
- `csi.reload` re-reads the configuration and restarts the listener.

## Using the sidecars

nginx exposes the controller on the UI ports under `/csi.v1.` (HTTP/2 is
required; port 80 accepts cleartext h2c, port 443 uses TLS), forwarding to the
Unix socket.  The Go `truenas-csi` binary keeps serving a pod-local Unix
socket for the sidecars and proxies all controller RPCs to nginx:

```yaml
default:
  csi-address: truenas.example.com:80
  apikey: "1-abcd..."
```

The NAS key must match the `truenas-csi.dravanet.net/nas` StorageClass
parameter, or be `default` when that parameter is omitted.  Use `:443` instead
if the Go proxy is configured with TLS.

A TCP listener can still be enabled with `server.listen`, for example
`0.0.0.0:50051`, for custom clients.  Those clients must send the
`authorization: Bearer <id>-<secret>` metadata themselves; standard sidecars
cannot, so use the Go proxy for them.

## Regenerating the stubs

The vendored `csi.proto` is copied verbatim from
`container-storage-interface/spec` tag `v1.13.0`.  The same file is used by
the Go driver in `truenas-csi/pkg/csi/csi.proto`.

The generated files live in `proto/` and are committed.  Regenerate them with
`grpcio-tools==1.84.0` (the compiler bundled with that release generates
protobuf 7.35.1 stubs):

```console
python proto/generate.py
```

The runtime requirements are `grpcio>=1.84.0` and `protobuf>=7.35.1`.

The script also rewrites the `csi_pb2_grpc.py` import to a package-relative
import.
