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

`python -B -m unittest -v` runs both the original admission tests and
`test_resume_acceptance.py`, which contains the B=64 KiB acceptance sequence
and the 32 MiB overlapping-segment concurrency/disk check.

```text
admitted=100 reserved=6 competing=503
interrupted=400 remaining_files=0
retry=100 committed=201 bytes=abcdef
```

## Resumable single-object mode

Construct the spool with `total_length` to enable out-of-order, resumable
delivery for one object:

```python
spool = Spool(directory, capacity, total_length=1024 * 1024 * 1024)
server = ThreadingHTTPServer(("127.0.0.1", 0), handler(spool))
```

When `total_length` is omitted, the original `POST /uploads` behavior and
`Spool.reserved` contract are unchanged.

In resumable mode:

- `total_length`, every segment offset, and every segment length are multiples
  of 64 KiB. `total_length` is at most 1 TiB and `capacity` is at most 64 MiB.
- `POST /segments/<offset>` uses one `Content-Length` and
  `Expect: 100-continue`. Invalid framing returns `417`; bad range/alignment
  returns `400`; a declaration longer than `capacity` returns `413`; an offset
  below the consumption watermark returns `410`.
- The full declared length is reserved before `100 Continue`. At most eight
  segments may be in flight. Admission uses
  `reserved + retained + declared_length <= capacity`; insufficient slots or
  space return `503`.
- A complete segment is rechecked at commit time. Crossing the watermark gives
  `410`; an inconsistent overlapping byte gives `409`; identical overlapping
  content is accepted and returns `201`. Failed commits publish no new bytes.
- `Spool.reserved` is the sum of all active declared lengths.
  `Spool.retained` is the logical length of committed, unconsumed,
  address-deduplicated bytes.
- `GET /prefix?limit=N` (`1 <= N <= 64 MiB`) returns the contiguous committed
  prefix starting at the watermark. No available byte returns `204`; otherwise
  it returns `200` with `Content-Length`, `X-Prefix-Start`, `X-Prefix-End`
  (half-open), and `X-Prefix-Token`. Only one prefix may be sending at a time;
  a competing read returns `409`.
- `POST /ack` with an empty body and `X-Prefix-Token` plus `X-Ack-End` confirms
  a completely sent prefix. The end may be non-aligned but must be strictly
  after the prefix start and at most the prefix end. Success returns `204`,
  advances the watermark, and invalidates the token. Unfinished, failed,
  expired, or out-of-range acknowledgements return `409` without changing the
  watermark; missing or malformed parameters return `400`.
- Every final response in resumable mode closes the connection.

All payload bytes—staging files, committed segment files, duplicate ranges, and
renames—remain under `directory/body`. Committed overlapping ranges are
verified identical and then holed-punched in the new staging file; ACK
consumption uses aligned Linux punch-hole operations. The implementation
streams bodies in 64 KiB chunks. The acceptance tests also sum
`st_blocks * 512` under `body` and assert the required
`capacity + 256 KiB` and `reserved + retained + 256 KiB` bounds.
