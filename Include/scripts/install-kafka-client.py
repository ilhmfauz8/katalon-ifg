"""Download the Kafka client to Drivers."""
from pathlib import Path
from urllib.request import urlopen
import hashlib

root = Path(__file__).resolve().parents[2]
url = "https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar"
raw = urlopen(url, timeout=60).read()
expected = urlopen(url + ".sha1", timeout=30).read().decode().strip()
assert hashlib.sha1(raw).hexdigest() == expected, "Downloaded Kafka client checksum mismatch"
target = root / "Drivers/kafka-clients-3.9.1.jar"
target.parent.mkdir(exist_ok=True)
target.write_bytes(raw)
print(f"Installed {target.name}; SHA-256 {hashlib.sha256(raw).hexdigest()}")
