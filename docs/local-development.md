# Local development

Prerequisites: Docker Engine/Desktop using **Linux containers**, Compose v2.24+
(supports `--wait`), GNU Make, Bash 4.3+, Python 3.10+, 8 GiB free Docker memory,
several GiB disk for image dependencies and volumes. The broker images contain
Java clients; no Kafka/Python client packages are installed on your host.
On Windows, use WSL2 with Docker Desktop integration and install GNU Make/Bash
there. Git Bash also runs the scripts, but add GNU Make separately and ensure
Python and Docker are on PATH. Native PowerShell does not run Bash Make recipes.

From a clean checkout:

```bash
cp .env.example .env
# Edit .env: set MINIO_ROOT_USER and MINIO_ROOT_PASSWORD (at least 8 chars).
# Keep the default exact versions; use a unique prefix per independent cluster.
make local-up
make status
make verify-cluster
make create-tiered-topic
make produce
make consume
make verify-tiered-storage
make verify-failover
```

The first build downloads checksum-verified Aiven archives and JMX agent. MinIO
is built from its pinned source-only community security release, since recent
community images are no longer reliably distributed. Source and transitive Go
modules use release source checksums and upstream `go.sum`. Build requires internet
access to registries, GitHub, Maven Central and the Go module proxy. Subsequent
builds reuse Docker cache. MinIO's AGPL license is retained in `/licenses`.

`local-up` returns only after bucket initialization and all three Kafka services
are healthy. Broker logs show plugin linkage failures and fail immediately when
classes are missing. `make local-down` preserves data; `make local-reset` warns
and requires typing `DELETE` before removing every project volume.
`CONFIRM_RESET=DELETE` permits unattended resets of disposable data. CI removes
its disposable project volumes through separate project-name-guarded cleanup.

Docker clients use `kafka-1:9092,kafka-2:9092,kafka-3:9092`. Host clients use
`localhost:19092,localhost:29092,localhost:39092` by default. All bindings are
loopback; CLIENT advertises `KAFKA_HOST_ADDRESS`. For a remote development client,
set a routable host DNS/IP and `KAFKA_HOST_BIND` before recreating containers.
This publishes unauthenticated PLAINTEXT: use only an isolated trusted development
network. Container applications must use the INTERNAL endpoint, since a host
CLIENT address like localhost points to the client container itself.

```bash
# Broker properties, plugin inventory, objects, topic metadata:
docker compose -f docker/docker-compose.yml logs kafka-1
bash scripts/describe-cluster.sh
# Metrics endpoints; Prometheus itself is optional.
curl http://localhost:19404/metrics
curl http://localhost:29404/metrics
curl http://localhost:39404/metrics
```

The producer creates about 47 MiB for the default count/record size, deliberately
without compression. Use a fresh topic for each deterministic produce/consume
sequence: repeat production appends more records and invalidates offset assertions.
`verify-cluster`, `verify-tiered-storage`, and `verify-failover` each create a unique
topic so they can be repeated safely. Verification evidence goes to ignored
`.artifacts/`. Test topics retain data for one day for tiered tests, and inherited
retention for cluster/failover tests. Remove them through Kafka when finished;
Kafka will clean remote objects according to its own retention/deletion process.

Disable tiering on a **new or reset cluster**:

```bash
export TIERED_STORAGE_ENABLED=false
make local-up
make verify-cluster
make create-topic
make produce
make consume
```

MinIO and its initializer are a disabled Compose profile and have no broker
dependencies in this mode. An already-running MinIO can be stopped with
`make local-down` before restarting without tiering. Broker-level disable on
existing tiered topics requires first following the migration procedure in
[tiered-storage.md](tiered-storage.md); turning it off prematurely loses remote
read access. `.env` is excluded from Git and Docker build context.

Production retention values live in the shared broker model and `KAFKA_*`
variables. `DEMO_*` overrides apply only to tiered-demo and verification topics.
The broker RSM cache path is recreated at startup and not a durable data tier.

Offline checks are `make check`; live acceptance is `make integration`. Without
GNU Make, run the corresponding `bash scripts/*.sh` recipes shown in Makefile.
