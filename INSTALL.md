# Installation and verification

1. Use Linux and Python 3.12 with SQLite support. Extract the versioned ZIP in a
   new writable directory. No dependency installation or broker is necessary.
2. From the toolkit directory:
   ```sh
   python3 --version
   python3 -c 'import sqlite3; print(sqlite3.sqlite_version)'
   sha256sum -c SHA256SUMS.txt
   python3 -B verify_release.py
   ```
3. Run individual examples, e.g. `python3 -B eventtime.py`,
   `python3 -B windows.py`, `python3 -B recovery.py`.
4. The full verifier requires Linux for its isolated SIGKILL laboratory. A nonzero
   exit is a failed or unsupported test, not a pass. Windows users may use a Linux
   environment; native Windows/macOS verification is not claimed.
