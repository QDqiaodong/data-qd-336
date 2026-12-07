from contextlib import contextmanager
from http.client import parse_headers
from http.server import ThreadingHTTPServer
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from ingress import Spool, handler


@contextmanager
def server(spool, *, read_timeout=2):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler(spool, read_timeout=read_timeout)) as http:
        http.daemon_threads = False
        thread = Thread(target=http.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield http.server_address
        finally:
            http.shutdown()
            thread.join()


@contextmanager
def client(address, length):
    with socket.create_connection(address, timeout=3) as conn:
        conn.sendall(f"POST /uploads HTTP/1.1\r\nHost: localhost\r\n"
                     f"Content-Length: {length}\r\nExpect: 100-continue\r\n\r\n".encode())
        with conn.makefile("rb") as stream:
            yield conn, stream


def response(stream):
    status = int(stream.readline().split()[1])
    return status, parse_headers(stream)


def exercise(directory):
    spool = Spool(directory, 6)
    with server(spool) as address:
        with client(address, 6) as (first, stream):
            admitted = response(stream)[0]
            held = spool.reserved
            with client(address, 1) as (_, next_stream):
                busy = response(next_stream)[0]
            first.sendall(b"ab")
            first.shutdown(socket.SHUT_WR)
            interrupted = response(stream)[0]
            stream.read()  # Server closed the socket after releasing its reservation.
        files_after_interrupt = len(list(Path(directory).iterdir()))
        with client(address, 6) as (retry, stream):
            retry_status = response(stream)[0]
            retry.sendall(b"abcdef")
            committed, headers = response(stream)
            stream.read()
        saved = (Path(directory) / headers["X-Upload-Receipt"]).read_bytes()
    return admitted, held, busy, interrupted, files_after_interrupt, retry_status, committed, saved


class UploadTests(unittest.TestCase):
    def test_reservation_is_held_until_interrupted_body_is_cleaned(self):
        with TemporaryDirectory() as directory:
            self.assertEqual(exercise(directory), (100, 6, 503, 400, 0, 100, 201, b"abcdef"))

    def test_oversize_is_refused_before_body_and_leaves_capacity(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, 4)
            with server(spool) as address, client(address, 5) as (_, stream):
                self.assertEqual(response(stream)[0], 413)
                self.assertEqual(spool.reserved, 0)
            self.assertEqual(list(Path(directory).iterdir()), [])

    def test_stalled_upload_times_out_and_cleans_the_spool(self):
        with TemporaryDirectory() as directory:
            spool = Spool(directory, 4)
            with server(spool, read_timeout=0.2) as address, client(address, 4) as (_, stream):
                self.assertEqual(response(stream)[0], 100)
                self.assertEqual(response(stream)[0], 408)
                stream.read()
                self.assertEqual(spool.reserved, 0)
                self.assertEqual(list(Path(directory).iterdir()), [])
