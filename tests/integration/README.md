# Live acceptance

The Make targets invoke the same Bash scripts for local and EKS. Java tools are
compiled against exact Kafka 4.3.1 and run with the broker image's client libraries;
S3 checks use the plugin's exact AWS SDK and default credentials chain.

```bash
make local-up
make verify-cluster
make verify-tiered-storage
make verify-failover
# Existing deployed EKS:
TARGET=eks make verify-cluster
TARGET=eks make verify-tiered-storage
```

`verify-cluster` checks exactly three brokers, a fresh three-partition topic with
RF=3/ISR=3, 300 acknowledged records, and byte-exact consumption. `verify-failover`
stops local broker/controller 2, proves both existing reads and new `acks=all`
writes with min ISR=2, restores it even on failure, then checks ISR=3 again.

`verify-tiered-storage` uses a fresh one-partition RF=3 topic and 12,000 4KiB
deterministic records. It lists only that topic's remote prefix, checks the remote
metadata topic, requires global-start=0 and local-start>0, and checks physical
deletion of the base-zero log on every replica. It then seeks offset zero and
validates partition, offset, unique record key and full payload for every record.
Evidence is saved in `.artifacts/<topic>.txt`. A timeout or any failed assertion
returns nonzero. Changing record count/size or demo retention can prevent enough
segment rolling; this is an expected failure, never silently skipped.

Tests leave topics for diagnosis. Delete them with Kafka tooling when finished,
allowing Kafka to manage remote object cleanup. Do not manually delete S3 objects.
Do not run the broker-stop test on production traffic. Kubernetes controlled
failover can be assessed in a maintenance test by deleting one broker pod, observing
ISR at two and validating reads/writes while the operator replaces it; this is a
separate explicit operational exercise rather than an automatic EKS side effect.

CI performs actual local tests in a disposable Compose project. AWS deployment
and live EKS acceptance are run against your existing cluster and credentials;
offline tests cannot establish runtime scheduling or IAM success.
