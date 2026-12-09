"""Checksum-verified release assembly; excludes optional Confluent integrations."""
import hashlib
import http.client
import io
import json
from pathlib import Path
import random
import sys
import tarfile
import time
import urllib.error
import urllib.request
import zipfile

ARTIFACTS = {
    'core-1.1.1.tgz': ('https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.1.1/core-1.1.1.tgz', '053480aa4ea5d3b667df824b4c4425f469243df3c89fa8c50edbf9ec88300e4f'),
    's3-1.1.1.tgz': ('https://github.com/Aiven-Open/tiered-storage-for-apache-kafka/releases/download/v1.1.1/s3-1.1.1.tgz', '3e0ea6ce17033c1fcf74e0f6f292411cb3e2afcc1798b51125bb15e5b7500017'),
    'kafka-clients-4.3.1.jar': ('https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/4.3.1/kafka-clients-4.3.1.jar', '52501b7b47510c66f898871adaf6d2968ab7246561d44ced43643a8a587f0b36'),
    'kafka-storage-api-4.3.1.jar': ('https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-storage-api/4.3.1/kafka-storage-api-4.3.1.jar', 'bc2b22639fa554494461d101d599e01bae840d97c4f46e18fdf3d2fe41a47098'),
    'jmx_prometheus_javaagent-1.6.0.jar': ('https://github.com/prometheus/jmx_exporter/releases/download/1.6.0/jmx_prometheus_javaagent-1.6.0.jar', 'a95983fd96e865d2bcdf911cc500e7c82808c27ab9fd226bf96732b6c3d8c46e'),
    'slf4j-simple-2.0.17.jar': ('https://repo.maven.apache.org/maven2/org/slf4j/slf4j-simple/2.0.17/slf4j-simple-2.0.17.jar', 'ddfea59ac074c6d3e24ac2c38622d2d963895e17f70b38ed4bdae4d780be6964'),
}

ATTEMPTS = 7
BASE_DELAY = 2
MAX_DELAY = 60
RETRYABLE_STATUS = (429, 500, 502, 503, 504)

def retry_after(error):
    """Seconds requested by a Retry-After header, if it holds a number."""
    value = error.headers.get('Retry-After') if error.headers else None
    try:
        return max(0.0, float(value)) if value is not None else None
    except ValueError:
        return None  # HTTP-date form; fall back to exponential backoff

def download(url):
    for attempt in range(ATTEMPTS):
        try:
            with urllib.request.urlopen(url, timeout=120) as response:
                return response.read()
        except (urllib.error.URLError, http.client.IncompleteRead, ConnectionError, TimeoutError) as error:
            if isinstance(error, urllib.error.HTTPError) and error.code not in RETRYABLE_STATUS:
                raise
            if attempt == ATTEMPTS - 1:
                raise RuntimeError(f'Pinned artifact download failed after {ATTEMPTS} attempts: {url}') from error
            # Full-jitter exponential backoff, capped; honour the server's Retry-After when it asks for longer.
            delay = random.uniform(0, min(MAX_DELAY, BASE_DELAY * 2**(attempt+1)))
            if isinstance(error, urllib.error.HTTPError):
                delay = max(delay, min(MAX_DELAY, retry_after(error) or 0))
            print(f'Transient artifact download failure ({error}); retry {attempt+1}/{ATTEMPTS-1} in {delay:.1f}s: {url}', flush=True)
            time.sleep(delay)

def assemble(destination, cache=None):
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    plugin = destination / 'plugin'
    plugin.mkdir(exist_ok=True)
    inventory = {'included': {}, 'excluded': []}
    for name, (url, expected) in ARTIFACTS.items():
        cached = Path(cache) / name if cache else None
        if cached and cached.exists():
            data = cached.read_bytes()
            print(f'Using cached {name}', flush=True)
        else:
            print(f'Downloading {name}', flush=True)
            data = download(url)
        if hashlib.sha256(data).hexdigest() != expected:
            raise RuntimeError(f'{name}: SHA256 mismatch; refusing build')
        if cached and not cached.exists():
            cached.parent.mkdir(parents=True, exist_ok=True)
            cached.write_bytes(data)
        if name.endswith('.tgz'):
            with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
                for member in archive.getmembers():
                    if not member.isfile() or not member.name.endswith('.jar'):
                        continue
                    content = archive.extractfile(member).read()
                    filename = Path(member.name).name
                    with zipfile.ZipFile(io.BytesIO(content)) as jar:
                        confluent = any(n.startswith('io/confluent/') and n.endswith('.class') for n in jar.namelist())
                    # Hadoop's optional ZooKeeper discovery is irrelevant to Kafka/S3 mode.
                    if confluent or filename.startswith(('zookeeper-', 'curator-')):
                        inventory['excluded'].append(filename)
                        continue
                    target = plugin / filename
                    if target.exists() and target.read_bytes() != content:
                        raise RuntimeError(f'Conflicting runtime dependency {filename}')
                    target.write_bytes(content)
                    inventory['included'][filename] = hashlib.sha256(content).hexdigest()
        elif name.startswith('slf4j-simple-'):
            (plugin / name).write_bytes(data)
            inventory['included'][name] = hashlib.sha256(data).hexdigest()
        else:
            (destination / name).write_bytes(data)
    (destination / 'plugin-inventory.json').write_text(json.dumps(inventory, indent=2)+'\n')
    print(f"Assembled {len(inventory['included'])} runtime JARs; excluded {inventory['excluded']}")

if __name__ == '__main__':
    assemble(sys.argv[1], sys.argv[2] if len(sys.argv)>2 else None)
