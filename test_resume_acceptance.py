"""End-to-end acceptance checks for resumable Spool mode."""

from contextlib import contextmanager
from functools import lru_cache
import random
import socket
import time
import tracemalloc
import unittest
from http.client import parse_headers
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from http.server import ThreadingHTTPServer

from ingress import (
    BLOCK as B,
    DISK_MARGIN,
    IO_CHUNK,
    MAX_PREFIX_LIMIT,
    Spool,
    handler,
)


ONE_MIB = 1024 * 1024
ONE_TIB = 1024 ** 4


@contextmanager
def server(spool, read_timeout=10):
    httpd = ThreadingHTTPServer(
        ("127.0.0.1", 0), handler(spool, read_timeout=read_timeout)
    )
    httpd.daemon_threads = False
    thread = Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield httpd.server_address
    finally:
        httpd.shutdown()
        thread.join(5)
        httpd.server_close()


def wait_until(predicate, timeout=5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("timed out waiting for condition")


@lru_cache(maxsize=8)
def block_bytes(index):
    """Deterministic 64 KiB content for absolute logical block ``index``."""
    rng = random.Random(0x5EED_0000 + index * 1_000_003)
    return rng.randbytes(B)


def expected_chunk(start, size):
    result = bytearray(size)
    pos = start
    out = 0
    while out < size:
        block_index = pos // B
        block_offset = pos % B
        take = min(size - out, B - block_offset)
        block = block_bytes(block_index)
        result[out : out + take] = block[block_offset : block_offset + take]
        pos += take
        out += take
    return bytes(result)


def read_exact(stream, size):
    result = bytearray()
    while len(result) < size:
        chunk = stream.read(size - len(result))
        if not chunk:
            raise EOFError("unexpected end of prefix body")
        result.extend(chunk)
    return bytes(result)


class Client:
    def __init__(self, address, receive_buffer=None):
        self.sock = socket.create_connection(address, timeout=10)
        if receive_buffer is not None:
            self.sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer
            )
        self.stream = self.sock.makefile("rb")

    def send_request(self, method, target, length=None, expect=False, headers=()):
        lines = [f"{method} {target} HTTP/1.1", "Host: localhost"]
        if length is not None:
            lines.append(f"Content-Length: {length}")
        if expect:
            lines.append("Expect: 100-continue")
        for key, value in headers:
            lines.append(f"{key}: {value}")
        self.sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("ascii"))

    def read_response(self):
        line = self.stream.readline()
        if not line:
            raise ConnectionError("connection closed before response")
        status = int(line.split()[1])
        headers = parse_headers(self.stream)
        return status, headers

    def send_blocks(self, indices):
        for index in indices:
            self.sock.sendall(block_bytes(index))

    def close(self):
        try:
            self.stream.close()
        finally:
            self.sock.close()


def ack(address, token, end):
    client = Client(address)
    try:
        client.send_request(
            "POST",
            "/ack",
            length=0,
            headers=(
                ("X-Prefix-Token", token),
                ("X-Ack-End", str(end)),
            ),
        )
        status, _headers = client.read_response()
        return status
    finally:
        client.close()


def compare_prefix(stream, start, end):
    pos = start
    while pos < end:
        size = min(IO_CHUNK, end - pos)
        got = read_exact(stream, size)
        wanted = expected_chunk(pos, size)
        assert got == wanted, f"prefix mismatch at {pos}"
        pos += size


def wait_for_token(spool, token, status="sent"):
    wait_until(
        lambda: spool._prefix is not None
        and spool._prefix.token == token
        and spool._prefix.status == status
    )


def assert_body_bounds(spool, settled=False):
    allocated = spool.body_allocated_bytes()
    absolute_limit = spool.capacity + DISK_MARGIN
    assert allocated <= absolute_limit, (allocated, absolute_limit)
    if settled:
        settled_limit = spool.reserved + spool.retained + DISK_MARGIN
        assert allocated <= settled_limit, (allocated, settled_limit)
    return allocated


class ResumeAcceptanceTests(unittest.TestCase):
    def test_narrative_acceptance(self):
        b = B
        capacity = 7 * b + b // 2 - 1
        total_length = ONE_TIB
        with TemporaryDirectory() as directory:
            spool = Spool(directory, capacity, total_length=total_length)
            with server(spool) as address:
                # [3B, 5B) is committed first.
                first = Client(address)
                first.send_request("POST", f"/segments/{3 * b}", 2 * b, expect=True)
                self.assertEqual(first.read_response()[0], 100)
                first.send_blocks([3, 4])
                self.assertEqual(first.read_response()[0], 201)
                first.close()
                self.assertEqual(spool.reserved, 0)
                self.assertEqual(spool.retained, 2 * b)
                assert_body_bounds(spool, settled=True)

                # Admit [0,3B) and [2B,4B) together.
                early = Client(address)
                early.send_request("POST", f"/segments/0", 3 * b, expect=True)
                self.assertEqual(early.read_response()[0], 100)

                overlapping = Client(address)
                overlapping.send_request(
                    "POST", f"/segments/{2 * b}", 2 * b, expect=True
                )
                self.assertEqual(overlapping.read_response()[0], 100)
                self.assertEqual(spool.reserved, 5 * b)

                # The [0,3B) upload stops after its first block.
                early.send_blocks([0])
                wait_until(
                    lambda: any(
                        path.stat().st_size >= b
                        for path in Path(spool.staging_directory).iterdir()
                        if path.is_file()
                    )
                )

                # [2B,4B) completes with identical overlapping block 3.
                overlapping.send_blocks([2, 3])
                status, _headers = overlapping.read_response()
                self.assertEqual(status, 201)
                overlapping.close()
                self.assertEqual(spool.retained, 3 * b)
                assert_body_bounds(spool)

                # Disconnect the partial [0,3B) request.
                early.sock.shutdown(socket.SHUT_WR)
                self.assertEqual(early.read_response()[0], 400)
                early.close()
                self.assertEqual(spool.reserved, 0)
                assert_body_bounds(spool, settled=True)

                # No contiguous prefix starts at the watermark.
                empty_prefix = Client(address)
                empty_prefix.send_request("GET", f"/prefix?limit={2 * b}")
                self.assertEqual(empty_prefix.read_response()[0], 204)
                empty_prefix.close()

                # Incorrect overlap [1B,3B) is rejected and reveals nothing.
                bad = Client(address)
                bad.send_request("POST", f"/segments/{b}", 2 * b, expect=True)
                self.assertEqual(bad.read_response()[0], 100)
                bad.send_blocks([1])
                wrong_block = block_bytes(2)
                wrong_block = wrong_block[:1] + bytes([wrong_block[0] ^ 0xFF]) + wrong_block[2:]
                bad.sock.sendall(wrong_block)
                self.assertEqual(bad.read_response()[0], 409)
                bad.close()
                self.assertEqual(spool.retained, 3 * b)
                assert_body_bounds(spool)

                # Correct [0,2B) fills the beginning.
                supplement = Client(address)
                supplement.send_request("POST", "/segments/0", 2 * b, expect=True)
                self.assertEqual(supplement.read_response()[0], 100)
                supplement.send_blocks([0, 1])
                self.assertEqual(supplement.read_response()[0], 201)
                supplement.close()
                self.assertEqual(spool.retained, 5 * b)
                assert_body_bounds(spool, settled=True)

                # Keep another admitted duplicate [0,2B) request in flight.
                held = Client(address)
                held.send_request("POST", "/segments/0", 2 * b, expect=True)
                self.assertEqual(held.read_response()[0], 100)
                self.assertEqual(spool.reserved, 2 * b)

                # [5B,6B) cannot fit the remaining admission budget.
                rejected = Client(address)
                rejected.send_request("POST", f"/segments/{5 * b}", b, expect=True)
                status, _headers = rejected.read_response()
                self.assertEqual(status, 503)
                rejected.close()
                self.assertEqual(spool.reserved, 2 * b)

                # Pull exactly 2B and acknowledge a non-aligned prefix end.
                prefix = Client(address)
                prefix.send_request("GET", f"/prefix?limit={2 * b}")
                status, headers = prefix.read_response()
                self.assertEqual(status, 200)
                self.assertEqual(int(headers["Content-Length"]), 2 * b)
                self.assertEqual(int(headers["X-Prefix-Start"]), 0)
                self.assertEqual(int(headers["X-Prefix-End"]), 2 * b)
                token1 = headers["X-Prefix-Token"]
                compare_prefix(prefix.stream, 0, 2 * b)
                wait_for_token(spool, token1)
                prefix.close()

                ack_end = b // 2 + 1
                self.assertEqual(ack(address, token1, ack_end), 204)
                self.assertEqual(spool.watermark, ack_end)
                self.assertEqual(spool.retained, 5 * b - ack_end)
                assert_body_bounds(spool, settled=True)

                # The exact freed byte allows [5B,6B) immediately.
                new_segment = Client(address)
                new_segment.send_request(
                    "POST", f"/segments/{5 * b}", b, expect=True
                )
                self.assertEqual(new_segment.read_response()[0], 100)
                new_segment.send_blocks([5])
                self.assertEqual(new_segment.read_response()[0], 201)
                new_segment.close()
                self.assertEqual(spool.reserved, 2 * b)
                self.assertEqual(spool.retained, 6 * b - ack_end)
                assert_body_bounds(spool, settled=True)

                # The held duplicate now completes but is past the watermark.
                held.send_blocks([0, 1])
                self.assertEqual(held.read_response()[0], 410)
                held.close()
                self.assertEqual(spool.reserved, 0)
                self.assertEqual(spool.watermark, ack_end)
                self.assertEqual(spool.retained, 6 * b - ack_end)
                assert_body_bounds(spool, settled=True)

                # The next prefix starts at the non-aligned watermark.
                prefix2 = Client(address)
                prefix2.send_request("GET", f"/prefix?limit={6 * b}")
                status, headers = prefix2.read_response()
                self.assertEqual(status, 200)
                self.assertEqual(int(headers["X-Prefix-Start"]), ack_end)
                self.assertEqual(int(headers["X-Prefix-End"]), 6 * b)
                token2 = headers["X-Prefix-Token"]
                compare_prefix(prefix2.stream, ack_end, 6 * b)
                wait_for_token(spool, token2)
                prefix2.close()

                # The old token cannot move the watermark.
                self.assertEqual(ack(address, token1, 2 * b), 409)
                self.assertEqual(spool.watermark, ack_end)

                # Confirm the complete contiguous prefix through 6B.
                self.assertEqual(ack(address, token2, 6 * b), 204)
                self.assertEqual(spool.watermark, 6 * b)
                self.assertEqual(spool.retained, 0)
                assert_body_bounds(spool, settled=True)

                # The final block of a 1 TiB object is isolated far away.
                final_offset = total_length - b
                final = Client(address)
                final.send_request(
                    "POST", f"/segments/{final_offset}", b, expect=True
                )
                self.assertEqual(final.read_response()[0], 100)
                final.send_blocks([total_length // b - 1])
                self.assertEqual(final.read_response()[0], 201)
                final.close()
                self.assertEqual(spool.retained, b)

                final_prefix = Client(address)
                final_prefix.send_request("GET", f"/prefix?limit={MAX_PREFIX_LIMIT}")
                self.assertEqual(final_prefix.read_response()[0], 204)
                final_prefix.close()

                allocated = assert_body_bounds(spool, settled=True)
                self.assertLessEqual(
                    allocated, spool.reserved + spool.retained + DISK_MARGIN
                )
                # Every payload-bearing file is beneath directory/body.
                root_entries = list(Path(directory).iterdir())
                self.assertEqual([p.name for p in root_entries], ["body"])

    def test_large_overlap_concurrency_disk_and_memory(self):
        b = B
        capacity = 32 * ONE_MIB
        with TemporaryDirectory() as directory:
            spool = Spool(directory, capacity, total_length=32 * ONE_MIB)
            tracemalloc.start(25)
            try:
                with server(spool, read_timeout=10) as address:
                    first = Client(address)
                    first.send_request("POST", "/segments/0", 16 * ONE_MIB, expect=True)
                    self.assertEqual(first.read_response()[0], 100)

                    second = Client(address)
                    second_offset = 8 * ONE_MIB
                    second.send_request(
                        "POST",
                        f"/segments/{second_offset}",
                        16 * ONE_MIB,
                        expect=True,
                    )
                    self.assertEqual(second.read_response()[0], 100)
                    self.assertEqual(spool.reserved, 32 * ONE_MIB)

                    tracemalloc.reset_peak()
                    base_current = tracemalloc.get_traced_memory()[0]
                    for block_index in range(0, 16 * ONE_MIB // b):
                        first.sock.sendall(block_bytes(block_index))
                    self.assertEqual(first.read_response()[0], 201)
                    first.close()
                    _current, peak = tracemalloc.get_traced_memory()
                    self.assertLess(peak - base_current, 4 * ONE_MIB)

                    self.assertEqual(spool.reserved, 16 * ONE_MIB)
                    self.assertEqual(spool.retained, 16 * ONE_MIB)

                    tracemalloc.reset_peak()
                    base_current = tracemalloc.get_traced_memory()[0]
                    start_block = second_offset // b
                    for block_index in range(start_block, start_block + 16 * ONE_MIB // b):
                        second.sock.sendall(block_bytes(block_index))
                    self.assertEqual(second.read_response()[0], 201)
                    second.close()
                    _current, peak = tracemalloc.get_traced_memory()
                    self.assertLess(peak - base_current, 4 * ONE_MIB)

                    self.assertEqual(spool.reserved, 0)
                    self.assertEqual(spool.retained, 24 * ONE_MIB)
                    allocated = assert_body_bounds(spool, settled=True)
                    self.assertLessEqual(allocated, 24 * ONE_MIB + DISK_MARGIN)
                    self.assertGreaterEqual(allocated, 24 * ONE_MIB)

                    # Start a large prefix and leave its body unread so the
                    # server is still sending.
                    prefix = Client(address)
                    prefix.send_request("GET", f"/prefix?limit={32 * ONE_MIB}")
                    status, headers = prefix.read_response()
                    self.assertEqual(status, 200)
                    prefix_length = 24 * ONE_MIB
                    self.assertEqual(int(headers["Content-Length"]), prefix_length)
                    token = headers["X-Prefix-Token"]
                    wait_until(
                        lambda: spool._prefix is not None
                        and spool._prefix.token == token
                        and spool._prefix.status == "sending"
                    )

                    competing = Client(address)
                    competing.send_request("GET", "/prefix?limit=1")
                    self.assertEqual(competing.read_response()[0], 409)
                    competing.close()

                    # Acknowledging an unfinished delivery is rejected.
                    self.assertEqual(ack(address, token, 8 * ONE_MIB + 1), 409)
                    self.assertEqual(spool.watermark, 0)

                    tracemalloc.reset_peak()
                    base_current = tracemalloc.get_traced_memory()[0]
                    compare_prefix(prefix.stream, 0, prefix_length)
                    wait_for_token(spool, token)
                    _current, peak = tracemalloc.get_traced_memory()
                    self.assertLess(peak - base_current, 4 * ONE_MIB)
                    prefix.close()

                    ack_end = 8 * ONE_MIB + 1
                    self.assertEqual(ack(address, token, ack_end), 204)
                    self.assertEqual(spool.watermark, ack_end)
                    self.assertEqual(
                        spool.retained, prefix_length - ack_end
                    )
                    allocated_after = assert_body_bounds(spool, settled=True)
                    self.assertLessEqual(
                        allocated_after,
                        spool.reserved + spool.retained + DISK_MARGIN,
                    )
                    # One non-aligned edge block plus the two unique extents.
                    self.assertLess(allocated_after, 17 * ONE_MIB)
            finally:
                tracemalloc.stop()

    def test_invalid_segment_and_ack_parameters(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, B, total_length=2 * B)
            with server(spool) as address:
                cases = [
                    ("POST", "/segments/not-a-number", B, True, 400),
                    ("POST", "/segments/1", B, True, 400),
                    ("POST", "/segments/0", B + 1, True, 400),
                    ("POST", "/segments/0", 2 * B + 1, True, 400),
                    ("POST", f"/segments/{2 * B}", B, True, 400),  # start at end
                    ("POST", "/segments/0", B, False, 417),
                ]
                for method, path, length, expect, expected in cases:
                    client = Client(address)
                    client.send_request(
                        method, path, length=length, expect=expect
                    )
                    status, _headers = client.read_response()
                    self.assertEqual(status, expected, (path, length, expected, status))
                    client.close()
                self.assertEqual(spool.reserved, 0)

                bad_limit = Client(address)
                bad_limit.send_request("GET", "/prefix?limit=0")
                self.assertEqual(bad_limit.read_response()[0], 400)
                bad_limit.close()

                missing_ack = Client(address)
                missing_ack.send_request("POST", "/ack", length=0)
                self.assertEqual(missing_ack.read_response()[0], 400)
                missing_ack.close()

                bad_ack_end = Client(address)
                bad_ack_end.send_request(
                    "POST",
                    "/ack",
                    length=0,
                    headers=(
                        ("X-Prefix-Token", "unknown"),
                        ("X-Ack-End", "not-int"),
                    ),
                )
                self.assertEqual(bad_ack_end.read_response()[0], 400)
                bad_ack_end.close()

                unknown_token = Client(address)
                unknown_token.send_request(
                    "POST",
                    "/ack",
                    length=0,
                    headers=(
                        ("X-Prefix-Token", "unknown"),
                        ("X-Ack-End", "1"),
                    ),
                )
                self.assertEqual(unknown_token.read_response()[0], 409)
                unknown_token.close()

    def test_refetch_invalidates_unacknowledged_token(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, B, total_length=2 * B)
            with server(spool) as address:
                committer = Client(address)
                committer.send_request("POST", "/segments/0", B, expect=True)
                self.assertEqual(committer.read_response()[0], 100)
                committer.send_blocks([0])
                self.assertEqual(committer.read_response()[0], 201)
                committer.close()

                first = Client(address)
                first.send_request("GET", f"/prefix?limit={B}")
                status, headers = first.read_response()
                self.assertEqual(status, 200)
                token1 = headers["X-Prefix-Token"]
                compare_prefix(first.stream, 0, B)
                wait_for_token(spool, token1)
                first.close()

                second = Client(address)
                second.send_request("GET", f"/prefix?limit={B}")
                status, headers = second.read_response()
                self.assertEqual(status, 200)
                token2 = headers["X-Prefix-Token"]
                compare_prefix(second.stream, 0, B)
                wait_for_token(spool, token2)
                second.close()

                self.assertEqual(ack(address, token1, B), 409)
                self.assertEqual(spool.watermark, 0)
                self.assertEqual(ack(address, token2, B), 204)
                self.assertEqual(spool.watermark, B)
                self.assertEqual(spool.retained, 0)

    def test_middle_overlap_keeps_same_file_extent_readable_after_ack(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, 16 * B, total_length=16 * B)
            with server(spool) as address:
                def commit(offset, indices):
                    client = Client(address)
                    client.send_request(
                        "POST", f"/segments/{offset}", len(indices) * B, expect=True
                    )
                    self.assertEqual(client.read_response()[0], 100)
                    client.send_blocks(indices)
                    self.assertEqual(client.read_response()[0], 201)
                    client.close()

                commit(0, [0])
                commit(B, [1, 2])
                commit(5 * B, [5, 6])
                # [2B,6B) overlaps blocks 2 and 5, leaving a middle piece in
                # the same published file as the new canonical extent.
                commit(2 * B, [2, 3, 4, 5])
                self.assertEqual(spool.retained, 7 * B)

                prefix = Client(address)
                prefix.send_request("GET", f"/prefix?limit={7 * B}")
                status, headers = prefix.read_response()
                self.assertEqual(status, 200)
                token = headers["X-Prefix-Token"]
                compare_prefix(prefix.stream, 0, 7 * B)
                wait_for_token(spool, token)
                prefix.close()

                ack_end = 4 * B + 1
                self.assertEqual(ack(address, token, ack_end), 204)
                self.assertEqual(spool.watermark, ack_end)
                self.assertEqual(spool.retained, 7 * B - ack_end)
                assert_body_bounds(spool, settled=True)

                next_prefix = Client(address)
                next_prefix.send_request("GET", f"/prefix?limit={7 * B}")
                status, headers = next_prefix.read_response()
                self.assertEqual(status, 200)
                self.assertEqual(int(headers["X-Prefix-Start"]), ack_end)
                self.assertEqual(int(headers["X-Prefix-End"]), 7 * B)
                compare_prefix(next_prefix.stream, ack_end, 7 * B)
                wait_for_token(spool, headers["X-Prefix-Token"])
                next_prefix.close()

    def test_eight_active_segments_then_503(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, 64 * ONE_MIB, total_length=16 * B)
            clients = []
            with server(spool) as address:
                try:
                    for index in range(8):
                        client = Client(address)
                        client.send_request(
                            "POST",
                            f"/segments/{index * B}",
                            B,
                            expect=True,
                        )
                        self.assertEqual(client.read_response()[0], 100)
                        clients.append(client)
                    self.assertEqual(spool.reserved, 8 * B)

                    ninth = Client(address)
                    ninth.send_request(
                        "POST", f"/segments/{8 * B}", B, expect=True
                    )
                    self.assertEqual(ninth.read_response()[0], 503)
                    ninth.close()
                    self.assertEqual(spool.reserved, 8 * B)
                finally:
                    for client in clients:
                        client.close()

    def test_segment_idle_timeout_releases_and_cleans(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, B, total_length=2 * B)
            with server(spool, read_timeout=0.2) as address:
                client = Client(address)
                client.send_request("POST", "/segments/0", B, expect=True)
                self.assertEqual(client.read_response()[0], 100)
                self.assertEqual(client.read_response()[0], 408)
                client.close()
                wait_until(lambda: spool.reserved == 0)
                self.assertEqual(
                    list(Path(spool.staging_directory).iterdir()), []
                )

    def test_repeated_one_byte_acks_keep_allocation_bounded(self):
        steps = 20_000
        with TemporaryDirectory() as directory:
            spool = Spool(directory, 8 * B, total_length=8 * B)
            with server(spool) as address:
                committer = Client(address)
                committer.send_request("POST", "/segments/0", 4 * B, expect=True)
                self.assertEqual(committer.read_response()[0], 100)
                committer.send_blocks([0, 1, 2, 3])
                self.assertEqual(committer.read_response()[0], 201)
                committer.close()

            for position in range(steps):
                delivery, status = spool.begin_prefix(1)
                self.assertEqual(status, 200)
                self.assertEqual((delivery.start, delivery.end), (position, position + 1))
                spool.mark_prefix_sent(delivery)
                self.assertEqual(spool.ack_prefix(delivery.token, position + 1), 204)

            self.assertEqual(spool.watermark, steps)
            self.assertEqual(spool.retained, 4 * B - steps)
            allocated = spool.body_allocated_bytes()
            self.assertLessEqual(allocated, spool.retained + DISK_MARGIN)
            self.assertLessEqual(allocated, 4 * B + DISK_MARGIN)


if __name__ == "__main__":
    unittest.main(verbosity=2)
