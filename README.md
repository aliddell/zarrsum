# zarrsum

Experimental dataset versioning for large Zarr datasets and reproducible job inputs.

The workflow has three parts:

1. **Version and publish.** Declare the dataset members and select the evidence that
   identifies a release. Publish a new metadata version without changing an older one.
2. **Transfer and verify.** Recover an exact retained release through local storage or
   S3. Keep locations separate from identity. Record what the operation checked.
3. **Load the selected inputs.** Prepare a job's files before loader construction.
   Keep that job on its selected version while other users publish updates.

The original Zarr-aware hasher remains available. The release and reference interfaces
are proof-of-concept extensions. Their formats and guarantees differ.

Status checked on 2026-11-25 against commit `bdfa6e7`.
The release and reference interfaces remain experimental.

## Choose an interface

| Need | Interface | Identity and behavior |
|---|---|---|
| Hash an existing Zarr dataset or pin an array/group | `zarrsum`, `zarrsum-manifest` | Normalized BLAKE3 Merkle IDs. Optional file-attribute policy. |
| Retain exact declared files and recover them through S3 | `zarrsum-release` | Separate retained-object release IDs. Publication retains bytes. Recovery checks complete content. |
| Register a producer revision, imported digests, or sampled evidence | `python -m zarrsum.revision_refs` | A SHA-256 document ID identifies the declared metadata and evidence. Registration does not copy payloads. |
| Share a reference through the catalog and prepare job inputs | `zarrsum-reference` | Freezes an exact reference resolution. Prepares metadata and hard-linked payloads from mounted storage. |

These IDs and release formats are not interchangeable.
A document that contains a producer assertion does not establish full-byte integrity.
The newer reference workflow does not yet stage its payloads from S3.

## Install

Use Python 3.10 or later. From a checkout of the required published revision:

```sh
pip install -e .
```

The base package requires `blake3`. For S3 workflows:

```sh
pip install -e '.[remote]'
```

Install rclone separately for native directory transfers. Direct OZX output uses the
SDK instead. Catalog workflows also require the actual Scientific Dataset Catalog client
from an authorized source. The optional Hermes adapter requires a compatible Hermes
build and Python 3.11 or later. See [HERMES.md](HERMES.md).

## Hash and pin existing data

```sh
zarrsum /path/to/store.zarr
zarrsum /path/to/dataset --arrays --groups --json
zarrsum /path/to/store.zarr --policy inventory
zarrsum-manifest add manifest.json training_data /path/to/data
zarrsum-manifest verify manifest.json training_data
```

The default `bytes` policy reads and hashes every payload byte.
The `inventory` policy records payload length and mtime without reading payload contents.
Both policies hash metadata and non-Zarr files in full. They produce different formats:
`zarrsum-id/1` and `zarrsum-inv/2`. Attribute evidence can miss changed or corrupt bytes.

The Merkle hierarchy is chunk or shard, array, group, store, then dataset.
The hasher reads Zarr v2 and v3 key encodings. It hashes a complete shard as one file.
Under the bytes policy, node location, enumeration order, and file mtimes do not change
the ID. An equivalent chunk-key separator change does not change it.
Rechunking, resharding, or recompression changes the ID.
See [SPEC.md](SPEC.md) for the identity contract and test vectors.

The hasher supports parallel reads through `--workers`. It requires a stable source.
`--min-quiet SECONDS` checks recent mtimes. `--fence` checks file attributes after hashing.
Neither guard creates a snapshot or detects every possible concurrent edit.

A manifest can pin a whole dataset or a selected array/group:

```sh
zarrsum-manifest add manifest.json site_a /path/to/data --unit array --path g/a1
zarrsum-manifest verify manifest.json site_a
```

Keep the manifest in Git. DVC can store and transfer the bytes while this manifest
records the Zarr-aware ID. See [examples/dvc_demo.sh](examples/dvc_demo.sh).
The manifest verify command uses the recorded policy. An inventory pin is not a
fresh full-content check.

The Python interface is also available:

```python
import zarrsum

result = zarrsum.hash_dataset("/path/to/store.zarr", policy="bytes")
print(result["dataset_id"])
```

## Publish and recover retained releases

The computed-path publisher accepts a complete descriptor. It generates declared paths
instead of traversing the source tree. It retains each unique object's bytes.
It does not discover omitted sidecars or certify that the declared Zarr data is valid.

With a descriptor from [RELEASES.md](RELEASES.md):

```sh
zarrsum-release publish retained source descriptor.json \
  --source-id snapshot-A --assume-immutable-source --workers 8
zarrsum-release verify retained "$RELEASE_ID"
zarrsum-release restore retained "$RELEASE_ID" restored
```

`RELEASE_ID` is the complete ID returned by publication.
The source ID must name a stable revision. The flag records the caller's assertion;
it does not make mutable storage immutable. Retained bytes must remain protected.
Existing destinations are refused.

Publication supports partition checkpoints and explicit parent/change-list updates.
A supplied change list must be complete. It is an assertion, not automatic change
detection. Omitted changes select the retained parent's bytes.
The original hasher does not gain a persistent incremental cache from this interface.

### S3 and alternative locations

Configure private SDK credentials, a matching private rclone configuration, and a named
remote as described in [RELEASES.md](RELEASES.md) and [LOCATIONS.md](LOCATIONS.md).
Credential values do not belong in release documents.

Set the endpoint, bucket, and region for your store. Create an SDK profile named
`dataset-publisher` and a matching rclone remote named `payload` before this command:

```sh
zarrsum-release remote --config remotes.json add test \
  --endpoint "$S3_ENDPOINT" --bucket "$S3_BUCKET" --prefix retained \
  --region "$S3_REGION" --addressing-style path --profile dataset-publisher \
  --rclone-remote payload --rclone-config /private/rclone.conf
```

The SDK and rclone credentials, endpoint, region, and addressing mode must agree.
The rclone S3 configuration must explicitly set `env_auth=false` and `force_path_style`.
Use HTTPS for public endpoints. HTTP is restricted to numeric private addresses.

For an already configured remote:

```sh
zarrsum-release push "$SENDER" "$RELEASE_ID" --remote test \
  --remotes remotes.json --evidence evidence/push --transfer-batch-size 1024
zarrsum-release pull "$CACHE" "$RELEASE_ID" "$CHECKOUT" --remote test \
  --remotes remotes.json --evidence evidence/pull --transfer-batch-size 1024
```

Direct rclone needs no Hermes service. The release layer checks graph membership,
lengths, BLAKE3 digests, reused cache objects, and destination content.
Transfer success alone is not a release verification receipt.
An interrupted push can retry its frozen plan with `--resume-plan` and `--plan-digest`.
Keep the plan index and its child files together. Partial-download reuse is not implemented.

`zarrsum-release prepare` can select a complete verified cache or an accessible declared
retained store. Its reference uses Hermes-shaped `storage_platform` and `location_uri`
fields. It supports local `reef`/`sf_hpc` stores in the matching execution context and
configured S3 stores. A location change does not change the release ID.
URI syntax does not provide credentials or a route between clusters.

Use `--rclone-binary` and `--rclone-sha256` to select and check an approved executable.
Without an expected digest, receipts record the observed binary without claiming an
approved pin. `--transfer-timeout` bounds each native subprocess.
The optional Hermes library and managed HTTP integrations are selected through Python.
They preserve release-layer checks. They do not deploy a service or add a general
managed CLI. See [HERMES.md](HERMES.md) and [MANAGED-TRANSFERS.md](MANAGED-TRANSFERS.md).

## Register references with an explicit evidence policy

For large retained datasets, a publisher can avoid a separate full scan by importing
digests or trusting a producer's exact revision. Registration creates a small release
document. It does not transfer data, verify an imported digest, or enforce retention.

| Registration mode | Payload work at registration | Limit |
|---|---|---|
| `full` | Hash every declared byte. | Requires a stable source. |
| `producer-digest` | No payload access. | Trusts supplied full BLAKE3 digests. |
| `immutable-reference` | No payload access. | Trusts the asserted retained storage version. |
| `producer-revision` | No payload access. | Trusts the producer's scoped revision, without requiring digests. |
| `header-footer` | Read up to 64 KiB at each end. | Misses changes outside those ranges. |
| `random-blocks` | Read up to eight 64 KiB blocks. | Misses unsampled changes. |
| `size-mtime` | Record length and nanosecond mtime. | Misses byte changes that preserve both attributes. |

All modes require complete declared membership. The document ID is not a digest of
all dataset bytes. Full payload digests use BLAKE3. See [REFERENCE-POC.md](REFERENCE-POC.md)
for descriptors and the separate verification policies.

```sh
python -m zarrsum.revision_refs register descriptor.json \
  --mode producer-revision --output A.release.json > A.registration.json
```

This command reads the descriptor only. The producer must retain the exact payload
revision. A metadata revision gets another document and ID while it can reuse the same
payload revision. Keep both documents and pin each experiment to its selected ID.

### Publish through the catalog and prepare job inputs

`zarrsum-reference` publishes shared documents and records their exact IDs in the
Scientific Dataset Catalog. It can list versions, resolve a selected ID, and freeze
that resolution for a job. See [REFERENCE-WORKFLOW.md](REFERENCE-WORKFLOW.md) for the
required publication configuration, catalog client, and complete commands.

Preparation uses that frozen resolution and an explicit verification policy:

```sh
zarrsum-reference prepare A.resolved.json --snapshot-id "$SNAPSHOT_ID" \
  --destination /path/to/this-job/inputs --local-platform reef \
  --verification reference-only > this-job.preparation.json
```

`reference-only` trusts payload identity and checks availability and declared lengths.
It does not hash payload contents. `full` requires recorded full digests and reads all
payload bytes. The receipt distinguishes these policies.

The job needs no catalog connection during preparation. It does not select latest.
It writes separate text metadata and hard-links payloads from a mounted candidate.
Hard links require the same filesystem and share bytes. They do not enforce immutability.
Missing all declared copies causes refusal; another version is not substituted.
This workflow does not yet stage reference-format payloads from S3.

## Loader integration and current evidence

A separate Katamari adapter prepares the selected inputs before manifest checks and
loader construction. The model adapter remains a private review patch outside this
package. Installing zarrsum does not install a general training launcher.
The optional catalog and submission modules also provide bounded integration interfaces;
they do not establish production deployment or automatic recovery from every dispatch loss.

Reef rehearsals on 2026-11-23 demonstrated two separate paths:

- S3 recovery of 294 logical HPA files and 16,004,606 bytes into an empty cache, then
  512 matching samples through four workers. The S3 fixture stopped before loading.
- Frozen-reference A/B metadata publication with 5,120 samples and 16 clean worker exits.
  A kept its original metadata while B was published. A replay passed with the catalog
  fixture stopped. Missing inputs refused before loading.

These used real HPA images, private fixture services, and CPU data loading.
They stopped before model construction. They do not establish GPU training,
checkpoint restart, production catalog operation, or one combined new-format S3 path.
See [REFERENCE-WORKFLOW.md](REFERENCE-WORKFLOW.md) for the reference workflow and
[LOCATIONS.md](LOCATIONS.md) for retained-release preparation.

## Direct OZX output

`zarrsum-release pull --ozx` writes a checked ZIP/ZIP64 archive directly from S3.
It creates no unpacked checkout or local payload cache. It preserves existing output.
It checks declared payload bytes and publishes no archive after incomplete recovery.
SDK read workers are separate from native directory-transfer batch settings.

```sh
zarrsum-release pull --ozx "$RELEASE_ID" output.ozx --remote test \
  --remotes remotes.json --evidence evidence/ozx
```

Archive-aware helpers and direct ZIP reads have passed bounded tests.
The current Katamari v2 metadata builder and reader still need archive-path integration.
No submitted OZX training result is claimed. See [RELEASES.md](RELEASES.md).

## Limits

These bounds apply to different interfaces. They are not organizational policy.

| Interface | Current bound |
|---|---|
| Retained-release remote graph | 200,000 declared files; 32 MiB per metadata or payload object. |
| Remote plan | 10,000 entries per child; at most 64 children; 64 KiB index and 32 MiB child documents. |
| Native copy batch | Direct rclone: 1–1,024 exact keys, default 64. Optional Hermes: at most 256. |
| Remote graph scratch | Private SQLite workspace; 8 MiB page cache and 2 GiB database bound per workspace. Other memory is additional. |
| Reference registration | 10,000 physical members and a 16 MiB descriptor. |
| Reference preparation | Mounted source and destination on the same filesystem. |
| OZX writer | Same remote graph/object bounds; ZIP member index remains in memory. |

Set `TMPDIR` to private scratch with sufficient capacity for remote graph processing.
Do not confuse a configured bound with a completed test at that size.
Two-host remote correctness passed at 100,000 distinct synthetic files.
Separate transfers of individual synthetic files up to 8 GiB did not remove the
release-object limit. Small-file and large-file experiments are not petabyte benchmarks.

## Tests and detailed guides

```sh
pip install -e '.[test,remote]'
pytest
```

Some integration checks require optional external packages or fixture tools.
Read their requirements before selecting a test subset.
The suite covers normalized identity, retained releases, corruption refusal, exact
transfer membership, reference evidence, catalog resolution, and submission state.

- [SPEC.md](SPEC.md): normalized Zarr IDs.
- [RELEASES.md](RELEASES.md): declared membership, retained publication, and recovery.
- [LOCATIONS.md](LOCATIONS.md): candidate locations and access configuration.
- [REFERENCE-POC.md](REFERENCE-POC.md): seven reference registration modes.
- [REFERENCE-WORKFLOW.md](REFERENCE-WORKFLOW.md): shared publication and frozen preparation.
- [HERMES.md](HERMES.md): optional library and HTTP transport integration.
- [MANAGED-TRANSFERS.md](MANAGED-TRANSFERS.md): managed submission and reconciliation contract.
