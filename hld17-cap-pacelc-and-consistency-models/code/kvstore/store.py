"""One replica's copy of the data, in memory: for every key, its newest version (or its siblings, after a conflict)."""
import threading

from versions import Version, newest


class Store:
    def __init__(self) -> None:
        self._data: dict[str, list[Version]] = {}
        self._lock = threading.Lock()
        self.applied = 0                                  # writes that changed something here
        self.ignored = 0                                  # writes this replica had already seen (or newer)

    def get(self, key: str) -> list[Version]:
        with self._lock:
            return list(self._data.get(key, []))

    def put(self, key: str, version: Version) -> bool:
        """Keep the new version unless this replica already has it or something newer; drop what it replaces.
        Returns True if it changed anything."""
        with self._lock:
            before = self._data.get(key, [])
            after = newest(before + [version])
            if not any(v is version for v in after):
                self.ignored += 1
                return False
            self._data[key] = after
            self.applied += 1
            return True

    def keys(self) -> list[str]:
        with self._lock:
            return list(self._data)
