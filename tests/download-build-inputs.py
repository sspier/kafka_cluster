"""Download pinned public build inputs for auditing and native Java validation."""
import hashlib
from pathlib import Path
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
DEST = ROOT / '.cache' / 'build-inputs'
DEST.mkdir(parents=True, exist_ok=True)
ARTIFACTS = {
    'core-1.1.1.tgz': ('https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.1.1/core-1.1.1.tgz', '053480aa4ea5d3b667df824b4c4425f469243df3c89fa8c50edbf9ec88300e4f'),
    's3-1.1.1.tgz': ('https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.1.1/s3-1.1.1.tgz', '3e0ea6ce17033c1fcf74e0f6f292411cb3e2afcc1798b51125bb15e5b7500017'),
    'kafka-clients-4.3.1.jar': ('https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/4.3.1/kafka-clients-4.3.1.jar', '52501b7b47510c66f898871adaf6d2968ab7246561d44ced43643a8a587f0b36'),
    'kafka-storage-api-4.3.1.jar': ('https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-storage-api/4.3.1/kafka-storage-api-4.3.1.jar', 'bc2b22639fa554494461d101d599e01bae840d97c4f46e18fdf3d2fe41a47098'),
    'jmx_prometheus_javaagent-1.6.0.jar': ('https://github.com/prometheus/jmx_exporter/releases/download/1.6.0/jmx_prometheus_javaagent-1.6.0.jar', 'a95983fd96e865d2bcdf911cc500e7c82808c27ab9fd226bf96732b6c3d8c46e'),
    'minio.tar.gz': ('https://codeload.github.com/minio/minio/tar.gz/refs/tags/RELEASE.2025-10-15T17-29-55Z', 'be6d0bd3696c3a13a35f02d3a0280b64319c67918b4501c5c3d87f96d000085c'),
    'slf4j-simple-2.0.17.jar': ('https://repo.maven.apache.org/maven2/org/slf4j/slf4j-simple/2.0.17/slf4j-simple-2.0.17.jar', 'ddfea59ac074c6d3e24ac2c38622d2d963895e17f70b38ed4bdae4d780be6964'),
}
for name, (url, expected) in ARTIFACTS.items():
    target = DEST / name
    if not target.exists():
        with urllib.request.urlopen(url, timeout=60) as response:
            target.write_bytes(response.read())
    digest = hashlib.sha256(target.read_bytes()).hexdigest()
    if expected and digest != expected:
        raise RuntimeError(f'{name}: SHA256 mismatch')
    print(f'{digest}  {name}', flush=True)
