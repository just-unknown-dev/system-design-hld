"""The service in the cold open is LLD01's code, byte for byte: compare app/lld01/ with LLD01's v1/."""
import hashlib
from pathlib import Path

HERE = Path(__file__).resolve().parent
OURS = HERE / "app" / "lld01"
LLD01 = HERE.parents[2] / "06-system-design-lld" / "lld01-what-is-low-level-design" / "code" / "v1"

same = 0
for ours in sorted(OURS.glob("*")):
    theirs = LLD01 / ours.name
    a = hashlib.sha256(ours.read_bytes()).hexdigest()[:12]
    b = hashlib.sha256(theirs.read_bytes()).hexdigest()[:12] if theirs.exists() else "missing"
    same += a == b
    print(f"{ours.name:<16} {a}  {'identical' if a == b else 'DIFFERENT: ' + b}")
print(f"{same} of {len(list(OURS.glob('*')))} files identical to LLD01 v1")
