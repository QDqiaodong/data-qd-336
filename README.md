# Upload spool admission

An HTTP/1.1 ingress reserves the entire declared temporary body size before it sends `100 Continue`. Configure the byte ceiling with `Spool` and install `handler(spool)` on a threaded HTTP server. A client submits `POST /uploads` with `Expect: 100-continue` and one positive `Content-Length`. The server streams to a private temporary file and returns `201` with an `X-Upload-Receipt` after the complete file becomes visible under that receipt.

A competing admitted-size request receives `503` when active reservations fill the spool. An oversized body gets `413`, unsupported upload framing gets `417`, premature EOF gets `400`, and an idle body read can get `408`. Temporary files are removed after failed requests and space is released when their handlers finish. The byte ceiling covers active uploads in one server process. Committed receipt files require separate retention. The server uses an idle socket timeout and does not promise persistence across a machine power loss.

## Run locally

Python 3.9+ with the standard library. The demo sends synthetic bytes through real HTTP over loopback and verifies the receipt file in a temporary directory.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
admitted=100 reserved=6 competing=503
interrupted=400 remaining_files=0
retry=100 committed=201 bytes=abcdef
```
