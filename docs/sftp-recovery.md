# SFTP read recovery

The shared Store backend owns connection recovery. InfiniFolder provides that
backend through InfiniSelect; consumer applications must not implement a second
SFTP client, decompress a source archive, or parse storage credentials.

Read-only metadata/channel setup already retries once. Transport loss and idle
timeouts during a positional range now also replace the failed connection and
repeat that exact range once. The destination is reset before replay. Existing
block devices verify the remote file's size and modification time when the SSH
session generation changes. They retain no idle channel or session reference.

Sequential streams reopen at the number of bytes actually returned to their
caller. Failed reads can touch a buffer without advancing that committed offset;
recovery overwrites those bytes rather than skipping or duplicating them. A
stream retries up to twice per failed read/open. Successful reads reset this
budget, so later independent disconnects can recover. A server that remains
unavailable still returns an explicit error rather than retrying forever.
Unexpected EOF before the declared length is a failure, not a successful short
copy. Skipping consumes through the same cursor. Closed readers never reconnect.

Before resuming, the stream compares remote size and modification time with its
original snapshot. A mismatch aborts so an import cannot join two known file
versions. SFTP v3 supplies no universal immutable revision/hash: unchanged size
and timestamp cannot prove content identity when a server changes data without
updating either. No remote file is rewritten or truncated by recovery.

Missing-file, permission, authentication and known changed-source failures are
not replayed as transport recovery. Cancellation exits without reconnecting.
Write callbacks, offset writes and buffered writes remain unreplayed; their
failures stay explicit. Connected retired sessions retain other active streams
until their owners close them.

The inactivity watchdog uses the configured timeout (15 seconds by default),
with actual SFTP byte progress renewing the deadline. It covers range get/read/
close and stream stat/open/read/close; it is not a cap on total transfer duration.
The previous two-minute minimum no longer hides a stopped transfer. Normal
channel/SSH setup has its existing separate bounded waits.

Diagnostics include `sftp.session.reconnect`, `sftp.session.reconnected`,
`sftp.session.reconnect.failed`, `sftp.stream.resume`/`resumed` with the exact byte
offset, and `sftp.stream.timeout` with the operation stage. The existing shared
RECONNECTING activity signal remains available to hosts.

## Verification

`ResumingSftpInputTest` checks committed offsets, failed-buffer writes, EOF,
reconnect limits, permission errors, skip/close, cancellation and the real
inactivity watchdog. Run the opt-in loopback integration fixture with installed
OpenSSH (`sshd` and `ssh-keygen`):

```sh
python3 scripts/fetch-dependencies.py
mkdir -p build
python3 scripts/test-sftp-reconnect.py -- --max-workers=1 --console=plain
```

The script generates temporary keys and media, binds only loopback, and injects
TCP disconnects while the real JSch stream/range readers run. It uses no personal
server or credentials and stops its server/removes fixtures afterwards. The test
checks byte-exact resumption, new SSH connections and changed-file rejection.
Passing this test does not establish recovery on every real server/network.

The real-server fixture also blackholes an established connection (rather than
closing TCP), checking that inactivity recovery completes within a bounded time
for both streams and ranges. JSch can erase a failed streamed READ request's
cause as plain `IOException("error")` before its connected flag changes; this
specific read failure also enters the bounded recovery path.

Executed verification: the standalone Store suite passed 131 tests with one
unrelated opt-in real-server test skipped. The generated loopback test ran (not
skipped), including TCP drops, blackholed connections, byte-exact stream/range
resumption and changed-source rejection. This uses the library's own pinned
Core/Stream dependency checkouts, generated keys and synthetic files only.
