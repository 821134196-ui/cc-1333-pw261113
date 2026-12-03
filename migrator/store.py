"""Filesystem-backed segment store with virtual-space accounting.

The protocol is the real one used by the migration design:

* writers stream into ``tmp/<segment>.<attempt>.part``; an interrupted write
  leaves a partial ``.part`` that is **never** referenced by the manifest;
* persistence means flush + fsync of the full payload, then
  ``os.replace`` into ``segments/<segment_id>`` and an atomic manifest update;
* the target stages transfers under ``staging/<transfer_id>/`` and only
  publishes after checksum verification;
* reclamation deletes published files and rewrites the manifest atomically.

Byte counters mirror the real files so peak temporary-space metrics come from
the same state transitions the protocol relies on.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

from .model import sha256_hex


class StoreError(RuntimeError):
    pass


class SegmentStore:
    def __init__(self, root: Path | str, name: str) -> None:
        self.root = Path(root)
        self.name = name
        self.seg_dir = self.root / "segments"
        self.tmp_dir = self.root / "tmp"
        self.stage_dir = self.root / "staging"
        self.out_dir = self.root / "out"
        for d in (self.seg_dir, self.tmp_dir, self.stage_dir, self.out_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.manifest_path = self.root / "manifest.json"
        self._manifest: dict[str, dict[str, Any]] = {}
        if self.manifest_path.exists():
            self._manifest = json.loads(self.manifest_path.read_text("utf-8"))

        # Accounting (bytes).
        self.final_bytes: int = sum(int(e["size"]) for e in self._manifest.values())
        self.writing_bytes: int = 0
        self.orphan_bytes: int = 0
        self.staging_bytes: int = 0
        self.output_bytes: int = sum(
            p.stat().st_size for p in self.out_dir.glob("*.out")
        )
        self._staging_sizes: dict[str, int] = {}
        #: orphan temp files registered by interrupted writes: path -> bytes
        self.orphan_files: dict[str, int] = {}

    # ---------------------------------------------------------------- manifest

    def _save_manifest(self) -> None:
        tmp = self.manifest_path.with_name("manifest.json.tmp")
        tmp.write_text(
            json.dumps(self._manifest, sort_keys=True, indent=2), encoding="utf-8"
        )
        os.replace(tmp, self.manifest_path)

    def manifest(self) -> dict[str, dict[str, Any]]:
        return dict(self._manifest)

    def entries(self) -> list[dict[str, Any]]:
        return [dict(e) for e in self._manifest.values()]

    def get_entry(self, segment_id: str) -> dict[str, Any] | None:
        e = self._manifest.get(segment_id)
        return dict(e) if e else None

    # ------------------------------------------------------------- source write

    def begin_write(self, segment_id: str, attempt: int, size: int) -> Path:
        """Create the open temp file and reserve ``size`` bytes of write space."""
        path = self.tmp_dir / f"{segment_id}.w{attempt}.part"
        if path.exists():
            path.unlink()
        path.touch()
        self.writing_bytes += size
        return path

    def complete_write(
        self,
        path: Path,
        segment_id: str,
        payload: bytes,
        meta: dict[str, Any],
    ) -> str:
        """Durably publish a fully written segment. Returns its sha256."""
        with open(path, "wb") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        digest = sha256_hex(payload)
        final_path = self.seg_dir / segment_id
        os.replace(path, final_path)
        self.writing_bytes -= len(payload)
        self.final_bytes += len(payload)
        self._manifest[segment_id] = {
            "segment_id": segment_id,
            "size": len(payload),
            "sha256": digest,
            **meta,
        }
        self._save_manifest()
        return digest

    def interrupt_write(self, path: Path, planned_size: int, prefix: bytes) -> int:
        """Simulate a killed writer: persist only the prefix, leave the orphan."""
        with open(path, "wb") as f:
            f.write(prefix)
            f.flush()
            os.fsync(f.fileno())
        actual = path.stat().st_size
        self.writing_bytes -= planned_size
        self.orphan_bytes += actual
        self.orphan_files[str(path)] = actual
        return actual

    def recover_orphans(self) -> tuple[int, int]:
        """Recovery sweep for the specific orphans left by killed writers."""
        count = 0
        freed = 0
        for sp, recorded_size in list(self.orphan_files.items()):
            p = Path(sp)
            if p.exists():
                try:
                    freed += p.stat().st_size
                except OSError:
                    freed += recorded_size
                p.unlink()
            count += 1
        self.orphan_files.clear()
        self.orphan_bytes = 0
        return count, freed

    def sweep_orphans(self) -> tuple[int, int]:
        """Full sweep of ``tmp/`` (barrier/finalization backstop)."""
        count, freed = self.recover_orphans()
        for p in self.tmp_dir.glob("*.part"):
            try:
                freed += p.stat().st_size
            except OSError:
                pass
            p.unlink()
            count += 1
        # Any stray manifest temp is not a segment; remove it too.
        mt = self.manifest_path.with_name("manifest.json.tmp")
        if mt.exists():
            mt.unlink()
        self.orphan_bytes = 0
        return count, freed

    def read_segment(self, segment_id: str) -> bytes:
        return (self.seg_dir / segment_id).read_bytes()

    # ------------------------------------------------------------- target ingest

    def begin_staging(self, transfer_id: str, segment_id: str, size: int) -> Path:
        d = self.stage_dir / transfer_id
        d.mkdir(parents=True, exist_ok=True)
        path = d / f"{segment_id}.part"
        path.touch(exist_ok=True)
        if transfer_id not in self._staging_sizes:
            self._staging_sizes[transfer_id] = size
            self.staging_bytes += size
        return path

    def commit_staging(
        self,
        transfer_id: str,
        segment_id: str,
        data: bytes,
        expected_sha: str,
    ) -> tuple[str, str]:
        """Verify and atomically publish a staged transfer.

        Returns ``(status, sha)`` where status is one of
        ``published`` / ``duplicate`` / ``bad_hash``.
        """
        path = self.stage_dir / transfer_id / f"{segment_id}.part"
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        digest = sha256_hex(data)

        if digest != expected_sha:
            self.discard_staging(transfer_id)
            return "bad_hash", digest

        existing = self._manifest.get(segment_id)
        if existing is not None:
            self.discard_staging(transfer_id)
            if existing["sha256"] == digest:
                return "duplicate", digest
            raise StoreError(
                f"segment {segment_id} already published with a different hash"
            )

        final_path = self.seg_dir / segment_id
        os.replace(path, final_path)
        self.discard_staging_accounting(transfer_id)
        self.final_bytes += len(data)
        self._manifest[segment_id] = {
            "segment_id": segment_id,
            "size": len(data),
            "sha256": digest,
            "ingested_by": "target-1",
        }
        self._save_manifest()
        return "published", digest

    def discard_staging(self, transfer_id: str) -> None:
        d = self.stage_dir / transfer_id
        if d.exists():
            shutil.rmtree(d, ignore_errors=True)
        self.discard_staging_accounting(transfer_id)

    def discard_staging_accounting(self, transfer_id: str) -> None:
        size = self._staging_sizes.pop(transfer_id, 0)
        self.staging_bytes -= size

    def write_output(self, segment_id: str, data: bytes) -> Path:
        path = self.out_dir / f"{segment_id}.out"
        path.write_bytes(data)
        self.output_bytes += len(data)
        return path

    # ------------------------------------------------------------- reclamation

    def reclaim_segment(self, segment_id: str, expected_sha: str | None = None) -> int:
        """Delete one published source segment after fenced confirmation."""
        entry = self._manifest.get(segment_id)
        if entry is None:
            return 0  # idempotent reclamation
        if expected_sha is not None and entry["sha256"] != expected_sha:
            raise StoreError(
                f"reclaim fence mismatch for {segment_id}: "
                f"manifest={entry['sha256']} expected={expected_sha}"
            )
        freed = int(entry["size"])
        path = self.seg_dir / segment_id
        if path.exists():
            path.unlink()
        del self._manifest[segment_id]
        self._save_manifest()
        self.final_bytes -= freed
        return freed

    def reclaim_all(self) -> tuple[int, int]:
        """Final reclamation: delete every segment and sweep temp orphans."""
        freed_final = self.final_bytes
        for p in self.seg_dir.glob("*"):
            if p.is_file():
                p.unlink()
        self._manifest.clear()
        self._save_manifest()
        self.final_bytes = 0
        orphan_count, orphan_freed = self.sweep_orphans()
        return freed_final, orphan_freed

    # ------------------------------------------------------------------ metrics

    def snapshot(self) -> dict[str, int]:
        return {
            "final": self.final_bytes,
            "writing": self.writing_bytes,
            "orphan": self.orphan_bytes,
            "staging": self.staging_bytes,
            "output": self.output_bytes,
        }

    def temp_bytes(self) -> int:
        return self.writing_bytes + self.orphan_bytes + self.staging_bytes

    def files_on_disk(self) -> list[str]:
        return [
            str(p.relative_to(self.root))
            for p in self.root.rglob("*")
            if p.is_file() and p.name != "manifest.json"
        ]
