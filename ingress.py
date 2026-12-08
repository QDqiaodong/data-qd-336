"""Loopback-compatible HTTP upload admission and out-of-order spooling.

The original ``Spool(directory, capacity)`` / ``handler(spool)`` contract is
unchanged.  Passing ``total_length`` enables the single-object resumable mode
with ``POST /segments/<offset>``, ``GET /prefix`` and ``POST /ack``.

All payload bytes in resumable mode are kept below ``directory/body``.  Each
committed segment is published as an immutable file; overlapping bytes are
verified before publication and the redundant overlapping ranges are punched
out.  Consumption is similarly removed with Linux hole punching so that the
allocated blocks stay bounded by the admission accounting plus a small margin.
"""

from __future__ import annotations

import ctypes
import os
from http.server import BaseHTTPRequestHandler
from pathlib import Path
import secrets
import socket
import tempfile
from threading import RLock
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4


BLOCK = 64 * 1024
MAX_TOTAL_LENGTH = 1024 ** 4  # 1 TiB
MAX_CAPACITY = 64 * 1024 * 1024  # 64 MiB
MAX_PREFIX_LIMIT = MAX_CAPACITY
DISK_MARGIN = 256 * 1024
MAX_ACTIVE_SEGMENTS = 8
IO_CHUNK = 64 * 1024

_FALLOC_FL_KEEP_SIZE = 0x01
_FALLOC_FL_PUNCH_HOLE = 0x02

_libc = ctypes.CDLL(None, use_errno=True)
_fallocate = _libc.fallocate
_fallocate.argtypes = [
    ctypes.c_int,
    ctypes.c_int,
    ctypes.c_longlong,
    ctypes.c_longlong,
]
_fallocate.restype = ctypes.c_int


def _strict_decimal(value):
    """Return a non-negative integer for a strict ASCII decimal header/query."""
    if not isinstance(value, str) or not value or not value.isascii():
        return None
    if not value.isdigit():
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _punch_hole(path, offset, length):
    """Punch a hole while keeping the file's logical size."""
    if length <= 0:
        return
    flags = _FALLOC_FL_PUNCH_HOLE | _FALLOC_FL_KEEP_SIZE
    fd = os.open(path, os.O_RDWR | getattr(os, "O_CLOEXEC", 0))
    try:
        result = _fallocate(fd, flags, offset, length)
        if result != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), path)
    finally:
        os.close(fd)


def _punch_consumed_range(path, start, end):
    """Punch all complete filesystem blocks in a consumed source range.

    The block containing the new consumption boundary is left allocated.  This
    keeps repeated small acknowledgements from leaving one allocated block per
    acknowledgement while still releasing every fully consumed block in one
    aligned operation.
    """
    if end <= start:
        return
    try:
        block_size = os.stat(path).st_blksize or 4096
    except OSError:
        block_size = 4096
    if block_size <= 0:
        block_size = 4096
    punch_start = start - (start % block_size)
    punch_end = end - (end % block_size)
    if punch_end > punch_start:
        _punch_hole(path, punch_start, punch_end - punch_start)


def _ranges_equal(left_path, left_offset, right_path, right_offset, length):
    """Compare two file ranges in fixed-size chunks without buffering a segment."""
    with open(left_path, "rb") as left, open(right_path, "rb") as right:
        left.seek(left_offset)
        right.seek(right_offset)
        remaining = length
        while remaining:
            chunk_size = min(remaining, IO_CHUNK)
            left_chunk = left.read(chunk_size)
            right_chunk = right.read(chunk_size)
            if len(left_chunk) != chunk_size or len(right_chunk) != chunk_size:
                raise OSError("short read while comparing committed ranges")
            if left_chunk != right_chunk:
                return False
            remaining -= chunk_size
    return True


class PrefixDelivery:
    """A token and the immutable extent snapshot sent for one prefix."""

    __slots__ = ("token", "start", "end", "ranges", "status")

    def __init__(self, start, end, ranges):
        self.token = secrets.token_hex(16)
        self.start = start
        self.end = end
        # Each item is (path, file_offset, byte_length).
        self.ranges = ranges
        # sending -> sent -> acked; sending/sent/failed are observable states.
        self.status = "sending"


class SegmentUpload:
    """One admitted ``POST /segments`` request and its private staging file."""

    __slots__ = (
        "offset",
        "length",
        "temp_path",
        "published_path",
        "reservation_active",
        "committed",
        "id",
    )

    def __init__(self, offset, length):
        self.id = secrets.token_hex(16)
        self.offset = offset
        self.length = length
        self.temp_path = None
        self.published_path = None
        self.reservation_active = True
        self.committed = False


class Spool:
    def __init__(self, directory, capacity, *, total_length=None):
        capacity = _as_integral(capacity, "capacity")
        if capacity <= 0:
            raise ValueError("capacity must be positive")

        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.capacity = capacity
        self.total_length = total_length

        self._lock = RLock()
        self._reserved = 0
        self._active_segments = 0
        self._watermark = 0

        # Disjoint, sorted logical extents currently available to prefix reads.
        # Tuple: (logical_start, logical_end, backing_path, file_offset).
        self._extents = []
        self._prefix = None

        if total_length is not None:
            total_length = _as_integral(total_length, "total_length")
            if total_length < 0 or total_length > MAX_TOTAL_LENGTH:
                raise ValueError("total_length must be at most 1 TiB")
            if total_length % BLOCK != 0:
                raise ValueError("total_length must be a multiple of 64 KiB")
            if capacity > MAX_CAPACITY:
                raise ValueError("capacity must be at most 64 MiB")

            self.total_length = total_length
            self.body_directory = self.directory / "body"
            self.staging_directory = self.body_directory / "staging"
            self.segment_directory = self.body_directory / "segments"
            self.staging_directory.mkdir(parents=True, exist_ok=True)
            self.segment_directory.mkdir(parents=True, exist_ok=True)
        else:
            self.body_directory = None
            self.staging_directory = None
            self.segment_directory = None

    @property
    def reserved(self):
        with self._lock:
            return self._reserved

    @property
    def retained(self):
        with self._lock:
            return sum(end - start for start, end, _, _ in self._extents)

    @property
    def watermark(self):
        with self._lock:
            return self._watermark

    def body_allocated_bytes(self):
        """Sum ``st_blocks * 512`` for every regular body file."""
        if self.body_directory is None:
            return 0
        total = 0
        for root, _directories, files in os.walk(self.body_directory):
            for filename in files:
                path = os.path.join(root, filename)
                try:
                    stat_result = os.stat(path)
                except FileNotFoundError:
                    continue
                total += stat_result.st_blocks * 512
        return total

    # ------------------------------------------------------------------
    # Original /uploads accounting and storage contract.
    # ------------------------------------------------------------------
    def reserve(self, length):
        with self._lock:
            if self._reserved + length > self.capacity:
                return False
            self._reserved += length
            return True

    def release(self, length):
        with self._lock:
            self._reserved -= length

    # ------------------------------------------------------------------
    # Resumable segment admission and commit.
    # ------------------------------------------------------------------
    def admit_segment(self, offset, length):
        """Admit a segment.  Returns ``(session, http_status)``."""
        with self._lock:
            if offset < self._watermark:
                return None, 410
            if self._active_segments >= MAX_ACTIVE_SEGMENTS:
                return None, 503

            retained = sum(end - start for start, end, _, _ in self._extents)
            if self._reserved + retained + length > self.capacity:
                return None, 503

            self._reserved += length
            self._active_segments += 1
            return SegmentUpload(offset, length), 200

    def finish_segment(self, session):
        """Release a segment reservation exactly once."""
        with self._lock:
            if session.reservation_active:
                session.reservation_active = False
                self._reserved -= session.length
                self._active_segments -= 1

    def commit_segment(self, session):
        """Validate and publish a fully received segment.

        The caller has already streamed exactly ``session.length`` bytes to
        ``session.temp_path``.  The commit checks the consumption watermark and
        every currently committed overlapping byte before making any new byte
        visible.
        """
        start = session.offset
        end = start + session.length

        with self._lock:
            if session.committed:
                return 201

            # A segment whose start is at or below the watermark is consumed.
            # Equality is legal: half-open consumption has consumed [0, w).
            if start < self._watermark:
                return 410

            overlaps = []
            for extent_start, extent_end, path, file_offset in self._extents:
                overlap_start = max(start, extent_start)
                overlap_end = min(end, extent_end)
                if overlap_start < overlap_end:
                    temp_offset = overlap_start - start
                    source_offset = file_offset + (overlap_start - extent_start)
                    overlaps.append(
                        (
                            overlap_start,
                            overlap_end,
                            path,
                            source_offset,
                            temp_offset,
                        )
                    )

            # Recheck all overlapping bytes against the current committed set.
            for _os, _oe, path, source_offset, temp_offset in overlaps:
                overlap_length = _oe - _os
                if not _ranges_equal(
                    session.temp_path,
                    temp_offset,
                    path,
                    source_offset,
                    overlap_length,
                ):
                    return 409

            covered = [(item[0], item[1]) for item in overlaps]
            new_pieces = []
            cursor = start
            for covered_start, covered_end in covered:
                if covered_start > cursor:
                    new_pieces.append((cursor, min(covered_start, end)))
                cursor = max(cursor, covered_end)
            if cursor < end:
                new_pieces.append((cursor, end))

            # The duplicate portions of the staging file are no longer needed
            # as allocated blocks; punch them before the atomic rename.  All
            # overlap content was just verified identical to committed bytes.
            for _os, _oe, _path, _source_offset, temp_offset in overlaps:
                overlap_length = _oe - _os
                _punch_hole(session.temp_path, temp_offset, overlap_length)

            if not new_pieces:
                # A fully overlapping, identical segment is a successful
                # no-new-coverage commit.  Its private staging file is removed
                # by the request handler.
                session.committed = True
                self.finish_segment(session)
                return 201

            published_path = self.segment_directory / f"{session.id}.segment"
            os.rename(session.temp_path, published_path)
            session.published_path = published_path

            for piece_start, piece_end in new_pieces:
                self._extents.append(
                    (
                        piece_start,
                        piece_end,
                        str(published_path),
                        piece_start - start,
                    )
                )
            self._extents.sort(key=lambda extent: extent[0])

            session.committed = True
            # Atomically move this declaration from "reserved" to committed
            # unique coverage.  New unique bytes <= declared length, so this
            # does not increase the reserved+retained admission total.
            self.finish_segment(session)
            return 201

    # ------------------------------------------------------------------
    # Prefix delivery and acknowledgement.
    # ------------------------------------------------------------------
    def begin_prefix(self, limit):
        """Create a prefix snapshot, or return ``(None, status)``."""
        with self._lock:
            current = self._prefix
            if current is not None and current.status == "sending":
                return None, 409

            watermark = self._watermark
            ordered = sorted(self._extents, key=lambda extent: extent[0])

            contiguous_end = watermark
            cursor = watermark
            for extent_start, extent_end, _path, _offset in ordered:
                if extent_end <= cursor:
                    continue
                if extent_start > cursor:
                    break
                cursor = extent_end
                contiguous_end = extent_end

            if contiguous_end <= watermark:
                return None, 204

            prefix_end = min(watermark + limit, contiguous_end)
            ranges = []
            position = watermark
            for extent_start, extent_end, path, file_offset in ordered:
                if extent_end <= position:
                    continue
                if extent_start > position:
                    break
                piece_start = max(position, extent_start)
                piece_end = min(extent_end, prefix_end)
                if piece_end > piece_start:
                    ranges.append(
                        (
                            path,
                            file_offset + (piece_start - extent_start),
                            piece_end - piece_start,
                        )
                    )
                position = piece_end
                if position >= prefix_end:
                    break

            delivery = PrefixDelivery(watermark, prefix_end, ranges)
            self._prefix = delivery
            return delivery, 200

    def mark_prefix_sent(self, delivery):
        with self._lock:
            if self._prefix is delivery and delivery.status == "sending":
                delivery.status = "sent"

    def mark_prefix_failed(self, delivery):
        with self._lock:
            if self._prefix is delivery and delivery.status == "sending":
                delivery.status = "failed"

    def ack_prefix(self, token, ack_end):
        """Validate and apply a prefix acknowledgement.  Returns HTTP status."""
        with self._lock:
            delivery = self._prefix
            if delivery is None or delivery.token != token:
                return 409
            if delivery.status != "sent":
                return 409
            if not (delivery.start < ack_end <= delivery.end):
                return 409

            watermark = self._watermark
            updated_extents = []
            punch_operations = []

            for extent_start, extent_end, path, file_offset in self._extents:
                if extent_end <= watermark or extent_start >= ack_end:
                    updated_extents.append(
                        (extent_start, extent_end, path, file_offset)
                    )
                    continue

                consumed_start = max(extent_start, watermark)
                consumed_end = min(extent_end, ack_end)
                source_start = file_offset + (consumed_start - extent_start)
                source_end = source_start + (consumed_end - consumed_start)
                punch_operations.append((path, source_start, source_end))

                if extent_start < consumed_start:
                    updated_extents.append(
                        (
                            extent_start,
                            consumed_start,
                            path,
                            file_offset,
                        )
                    )
                if consumed_end < extent_end:
                    updated_extents.append(
                        (
                            consumed_end,
                            extent_end,
                            path,
                            file_offset + (consumed_end - extent_start),
                        )
                    )

            # Punch before publishing the new watermark.  A failure here is
            # reported as a storage error by the HTTP layer and leaves the
            # token/watermark state unchanged.
            for path, source_start, source_end in punch_operations:
                _punch_consumed_range(path, source_start, source_end)

            self._extents = sorted(updated_extents, key=lambda extent: extent[0])
            self._watermark = ack_end
            delivery.status = "acked"
            self._prefix = None
            return 204


def _as_integral(value, name):
    if isinstance(value, bool):
        raise TypeError(f"{name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    raise TypeError(f"{name} must be an integer")


def handler(spool, *, read_timeout=2):
    class UploadHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        length = None
        _segment_session = None

        def setup(self):
            self.request.settimeout(read_timeout)
            super().setup()

        def handle_one_request(self):
            try:
                super().handle_one_request()
            finally:
                session = getattr(self, "_segment_session", None)
                if session is not None:
                    spool.finish_segment(session)
                    self._segment_session = None
                if self.length is not None:
                    spool.release(self.length)
                    self.length = None

        def log_message(self, format, *args):
            pass

        def respond(self, status, receipt=None):
            self.close_connection = True
            self.send_response(status)
            self.send_header("Connection", "close")
            self.send_header("Content-Length", "0")
            if receipt is not None:
                self.send_header("X-Upload-Receipt", receipt)
            self.end_headers()

        def _path(self):
            return urlsplit(self.path).path

        def _content_length(self):
            lengths = self.headers.get_all("Content-Length", [])
            if len(lengths) != 1:
                return None
            return _strict_decimal(lengths[0])

        def _has_continue_frame(self):
            expects = [value.lower() for value in self.headers.get_all("Expect", [])]
            return (
                self.headers.get("Transfer-Encoding") is None
                and expects == ["100-continue"]
            )

        # ----------------------------------------------------------------
        # Original /uploads endpoint.
        # ----------------------------------------------------------------
        def admit_legacy(self):
            if self.command != "POST" or self._path() != "/uploads":
                self.respond(404)
                return False
            length = self._content_length()
            if not self._has_continue_frame() or length is None:
                self.respond(417)
                return False
            digits = str(length)
            if len(digits) > len(str(spool.capacity)) or length > spool.capacity:
                self.respond(413)
                return False
            if not length:
                self.respond(400)
                return False
            if not spool.reserve(length):
                self.respond(503)
                return False
            self.length = length
            return True

        def receive_legacy(self):
            temp = None
            receipt = uuid4().hex
            status = 201
            try:
                with tempfile.NamedTemporaryFile(
                    dir=spool.directory, prefix=".upload-", delete=False
                ) as file:
                    temp = Path(file.name)
                    remaining = self.length
                    while remaining:
                        chunk = self.rfile.read1(min(remaining, IO_CHUNK))
                        if not chunk:
                            status = 400
                            break
                        file.write(chunk)
                        remaining -= len(chunk)
                if status == 201:
                    os.replace(temp, spool.directory / receipt)
                    temp = None
            except (TimeoutError, socket.timeout):
                status = 408
            except OSError:
                status = 500
            finally:
                if temp is not None:
                    temp.unlink(missing_ok=True)
            self.respond(status, receipt if status == 201 else None)

        # ----------------------------------------------------------------
        # Resumable segment endpoint.
        # ----------------------------------------------------------------
        def admit_segment(self):
            if self.command != "POST":
                self.respond(404)
                return False
            path = self._path()
            parts = path.split("/")
            # "/segments/<offset>" -> ['', 'segments', '<offset>']
            if (
                len(parts) != 3
                or parts[0] != ""
                or parts[1] != "segments"
                or not parts[2]
            ):
                self.respond(400)
                return False

            length = self._content_length()
            if not self._has_continue_frame() or length is None:
                self.respond(417)
                return False

            offset = _strict_decimal(parts[2])
            if offset is None:
                self.respond(400)
                return False

            if (
                length <= 0
                or length % BLOCK != 0
                or offset % BLOCK != 0
                or offset + length > spool.total_length
            ):
                self.respond(400)
                return False

            if length > spool.capacity:
                self.respond(413)
                return False

            session, status = spool.admit_segment(offset, length)
            if session is None:
                self.respond(status)
                return False

            self._segment_session = session
            return True

        def receive_segment(self, session):
            temp = None
            status = 500
            completed = False
            try:
                with tempfile.NamedTemporaryFile(
                    dir=spool.staging_directory,
                    prefix=".segment-",
                    suffix=".tmp",
                    delete=False,
                ) as file:
                    temp = Path(file.name)
                    session.temp_path = temp
                    remaining = session.length
                    while remaining:
                        chunk = self.rfile.read1(min(remaining, IO_CHUNK))
                        if not chunk:
                            status = 400
                            break
                        file.write(chunk)
                        remaining -= len(chunk)
                    else:
                        file.flush()
                        completed = True

                if completed:
                    status = spool.commit_segment(session)
            except (TimeoutError, socket.timeout):
                status = 408
            except OSError:
                status = 500
            finally:
                if session.published_path is None and temp is not None:
                    try:
                        temp.unlink(missing_ok=True)
                    except OSError:
                        pass
                spool.finish_segment(session)

            self.respond(status)

        # ----------------------------------------------------------------
        # Prefix and acknowledgement endpoints.
        # ----------------------------------------------------------------
        def handle_prefix(self):
            query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
            if list(query.keys()) != ["limit"] or len(query["limit"]) != 1:
                self.respond(400)
                return

            limit = _strict_decimal(query["limit"][0])
            if limit is None or not (1 <= limit <= MAX_PREFIX_LIMIT):
                self.respond(400)
                return

            delivery, status = spool.begin_prefix(limit)
            if delivery is None:
                self.respond(status)
                return

            try:
                self.close_connection = True
                self.send_response(200)
                self.send_header("Connection", "close")
                self.send_header("Content-Length", str(delivery.end - delivery.start))
                self.send_header("X-Prefix-Start", str(delivery.start))
                self.send_header("X-Prefix-End", str(delivery.end))
                self.send_header("X-Prefix-Token", delivery.token)
                self.end_headers()

                for path, offset, length in delivery.ranges:
                    remaining = length
                    with open(path, "rb") as body_file:
                        body_file.seek(offset)
                        while remaining:
                            chunk = body_file.read(min(remaining, IO_CHUNK))
                            if not chunk:
                                raise OSError("short prefix extent")
                            self.wfile.write(chunk)
                            remaining -= len(chunk)

                spool.mark_prefix_sent(delivery)
            except (TimeoutError, socket.timeout, OSError):
                spool.mark_prefix_failed(delivery)
                self.close_connection = True
            except Exception:
                spool.mark_prefix_failed(delivery)
                self.close_connection = True
                raise

        def handle_ack(self):
            tokens = self.headers.get_all("X-Prefix-Token", [])
            end_values = self.headers.get_all("X-Ack-End", [])
            if len(tokens) != 1 or len(end_values) != 1:
                self.respond(400)
                return
            token = tokens[0]
            if not token:
                self.respond(400)
                return

            ack_end = _strict_decimal(end_values[0])
            if ack_end is None:
                self.respond(400)
                return

            content_length = self.headers.get("Content-Length")
            if content_length is not None:
                declared = _strict_decimal(content_length)
                if declared is None or declared != 0:
                    self.respond(400)
                    return

            try:
                status = spool.ack_prefix(token, ack_end)
            except OSError:
                self.respond(500)
                return
            self.respond(status)

        # ----------------------------------------------------------------
        # HTTP method dispatch and Expect handling.
        # ----------------------------------------------------------------
        def handle_expect_100(self):
            path = self._path()
            if spool.total_length is not None and (
                path == "/segments" or path.startswith("/segments/")
            ):
                if not self.admit_segment():
                    return False
                return super().handle_expect_100()

            if spool.total_length is None:
                if not self.admit_legacy():
                    return False
                return super().handle_expect_100()

            return super().handle_expect_100()

        def do_GET(self):
            if spool.total_length is None:
                self.send_error(501)
                return
            if self._path() == "/prefix":
                self.handle_prefix()
            else:
                self.respond(404)

        def do_POST(self):
            path = self._path()
            if spool.total_length is None:
                if self.length is None:
                    self.respond(417)
                    return
                self.receive_legacy()
                return

            if path == "/segments" or path.startswith("/segments/"):
                session = self._segment_session
                if session is None:
                    if not self.admit_segment():
                        return
                    session = self._segment_session
                self.receive_segment(session)
            elif path == "/ack":
                self.handle_ack()
            else:
                self.respond(404)

    return UploadHandler
