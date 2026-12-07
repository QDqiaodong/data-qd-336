from tempfile import TemporaryDirectory

from test_ingress import exercise


with TemporaryDirectory() as directory:
    admitted, held, busy, interrupted, files, retry, committed, saved = exercise(directory)
    print(f"admitted={admitted} reserved={held} competing={busy}")
    print(f"interrupted={interrupted} remaining_files={files}")
    print(f"retry={retry} committed={committed} bytes={saved.decode()}")
