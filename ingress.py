"""Loopback-compatible HTTP upload admission with a bounded temporary spool."""

import os
from http.server import BaseHTTPRequestHandler
from pathlib import Path
import socket
from tempfile import NamedTemporaryFile
from threading import Lock
from uuid import uuid4


class Spool:
    def __init__(self, directory, capacity):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.capacity = capacity
        self._reserved = 0
        self._lock = Lock()

    @property
    def reserved(self):
        with self._lock:
            return self._reserved

    def reserve(self, length):
        with self._lock:
            if self._reserved + length > self.capacity:
                return False
            self._reserved += length
            return True

    def release(self, length):
        with self._lock:
            self._reserved -= length


def handler(spool, *, read_timeout=2):
    class UploadHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        length = None

        def setup(self):
            self.request.settimeout(read_timeout)
            super().setup()

        def handle_one_request(self):
            try:
                super().handle_one_request()
            finally:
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

        def admit(self):
            if self.command != "POST" or self.path != "/uploads":
                self.respond(404)
                return False
            lengths = self.headers.get_all("Content-Length", [])
            if ([value.lower() for value in self.headers.get_all("Expect", [])] != ["100-continue"]
                    or self.headers.get("Transfer-Encoding") is not None
                    or len(lengths) != 1 or not lengths[0].isascii()
                    or not lengths[0].isdecimal()):
                self.respond(417)
                return False
            digits = lengths[0].lstrip("0") or "0"
            if len(digits) > len(str(spool.capacity)) or int(digits) > spool.capacity:
                self.respond(413)
                return False
            length = int(digits)
            if not length:
                self.respond(400)
                return False
            if not spool.reserve(length):
                self.respond(503)
                return False
            self.length = length
            return True

        def handle_expect_100(self):
            if not self.admit():
                return False
            return super().handle_expect_100()

        def do_POST(self):
            if self.length is None:
                self.respond(417)
                return
            temp = None
            receipt = uuid4().hex
            status = 201
            try:
                with NamedTemporaryFile(dir=spool.directory, prefix=".upload-", delete=False) as file:
                    temp = Path(file.name)
                    remaining = self.length
                    while remaining:
                        chunk = self.rfile.read1(min(remaining, 65536))
                        if not chunk:
                            status = 400
                            break
                        file.write(chunk)
                        remaining -= len(chunk)
                if status == 201:
                    os.replace(temp, spool.directory / receipt)
            except (TimeoutError, socket.timeout):
                status = 408
            except OSError:
                status = 500
            finally:
                if temp is not None:
                    temp.unlink(missing_ok=True)
            self.respond(status, receipt if status == 201 else None)

    return UploadHandler
