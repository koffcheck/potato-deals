import copy
import glob
import json
import os
import tempfile
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def default_data() -> Dict[str, Any]:
    return {
        "settings": {
            "language": "en",
            "currency": "USD",
            "region": "us",
            "wishlist_mode": "steam",
            "steam_id": "",
            "steam_api_key": "",
            "wishlist_api_mode": "auto",
            "manual_wishlist": "",
            "discount_notify_threshold": 50,
            "view_mode": "compact",
            "sort_mode": "discount",
            "filter_on_sale": False,
            "filter_never_discounted": False,
            "filter_price_min": None,
            "filter_price_max": None,
            "itad_api_key": "",
        },
        "wishlist": [],
        "price_cache": {},
        "alerts": {},
        "rates_cache": {
            "base": "USD",
            "rates": {"USD": 1.0},
            "updated_at": None,
        },
        "meta": {
            "wishlist_last_sync": None,
            "price_last_sync": None,
            "rates_last_sync": None,
            "created_at": utc_now_iso(),
            "updated_at": utc_now_iso(),
        },
    }


MAX_BACKUPS = 3


class StorageWriteError(OSError):
    """Raised when the data file could not be written."""


class StorageReadError(OSError):
    """Raised when an existing data file could not be read."""


class DataStore:
    def __init__(self, base_dir: str, filename: str = "potato_data.json") -> None:
        self.base_dir = base_dir
        self.filename = filename
        self.file_path = os.path.join(base_dir, filename)
        self._lock = threading.RLock()
        self._ensure_storage()

    def _backup_paths(self) -> list:
        paths = glob.glob(f"{glob.escape(self.file_path)}.*.bak")
        paths.sort(key=lambda path: os.path.getmtime(path) if os.path.exists(path) else 0, reverse=True)
        return paths

    def _prune_backups(self) -> None:
        for stale in self._backup_paths()[MAX_BACKUPS:]:
            try:
                os.remove(stale)
            except OSError:
                pass

    def _backup_current_file(self, reason: str) -> None:
        if not os.path.exists(self.file_path):
            return
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup_path = f"{self.file_path}.{reason}.{timestamp}.bak"
        try:
            os.replace(self.file_path, backup_path)
        except OSError:
            pass
        self._prune_backups()

    def _read_json(self, path: str) -> Any:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)

    def _read_data_file(self) -> Any:
        """Reads the data file, riding out a short I/O or permission glitch."""
        for delay in (0.05, 0.2, None):
            try:
                return self._read_json(self.file_path)
            except FileNotFoundError:
                raise
            except OSError as err:
                if delay is None:
                    raise StorageReadError("storage_read_failed") from err
                time.sleep(delay)

    def _restore_from_backup(self) -> Optional[Dict[str, Any]]:
        for path in self._backup_paths():
            try:
                raw = self._read_json(path)
            except (OSError, ValueError):
                continue
            if isinstance(raw, dict):
                return raw
        return None

    def _ensure_storage(self) -> None:
        try:
            self._ensure_file()
        except OSError:
            # Last-resort fallback to avoid plugin crashes on permission issues.
            fallback_dir = os.path.join(tempfile.gettempdir(), "potato-deals")
            self.base_dir = fallback_dir
            self.file_path = os.path.join(fallback_dir, self.filename)
            self._ensure_file()

    def _ensure_file(self) -> None:
        os.makedirs(self.base_dir, mode=0o700, exist_ok=True)
        # Clean stale temp file left from an interrupted previous write.
        temp_path = f"{self.file_path}.tmp"
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass
        if os.path.exists(self.file_path):
            try:
                if os.path.getsize(self.file_path) == 0:
                    self._backup_current_file("empty")
            except OSError:
                pass
        if not os.path.exists(self.file_path):
            self._atomic_write(self._restore_from_backup() or default_data())

    def _atomic_write(self, data: Dict[str, Any]) -> None:
        os.makedirs(self.base_dir, mode=0o700, exist_ok=True)
        temp_path = f"{self.file_path}.tmp"
        # 0600: the file holds Steam / ITAD API keys.
        fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, self.file_path)
        try:
            dir_fd = os.open(self.base_dir, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass

    def _merge_defaults(self, data: Dict[str, Any]) -> Dict[str, Any]:
        merged = default_data()
        for key in ("settings", "wishlist", "price_cache", "alerts", "rates_cache", "meta"):
            if key in data:
                if isinstance(merged[key], dict) and isinstance(data[key], dict):
                    merged[key].update(data[key])
                else:
                    merged[key] = data[key]
        merged["meta"]["updated_at"] = merged["meta"].get("updated_at") or utc_now_iso()
        return merged

    def load(self) -> Dict[str, Any]:
        with self._lock:
            raw: Any = None
            try:
                # An unreadable file raises StorageReadError: working with defaults
                # here would let the next save wipe the user's real data.
                raw = self._read_data_file()
            except FileNotFoundError:
                raw = self._restore_from_backup() or default_data()
                try:
                    self._atomic_write(raw)
                except OSError:
                    pass
            except (ValueError, UnicodeDecodeError):
                # Genuinely corrupted content: keep a copy and recover.
                self._backup_current_file("corrupt")
                raw = self._restore_from_backup() or default_data()
                try:
                    self._atomic_write(raw)
                except OSError:
                    pass

            if not isinstance(raw, dict):
                self._backup_current_file("invalid_root")
                raw = self._restore_from_backup() or default_data()
                try:
                    self._atomic_write(raw)
                except OSError:
                    pass
            merged = self._merge_defaults(raw)
            return copy.deepcopy(merged)

    def save(self, data: Dict[str, Any]) -> Dict[str, Any]:
        with self._lock:
            normalized = self._merge_defaults(data)
            normalized["meta"]["updated_at"] = utc_now_iso()
            try:
                self._atomic_write(normalized)
            except OSError as err:
                raise StorageWriteError("storage_write_failed") from err
            return copy.deepcopy(normalized)
