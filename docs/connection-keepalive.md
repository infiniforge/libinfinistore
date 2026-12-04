# Network connection keep-alives

Remote backends in Store own keep-alives. Applications continue to select/list/
read through InfiniSelect and Folder's provider; they need no protocol clients,
credentials or independent heartbeat services.

| Backend | Periodic signal while owned and connected |
| --- | --- |
| SFTP | Existing SSH server-alive request after 30 seconds of inbound inactivity; explicit maximum of three unanswered requests, plus TCP SO_KEEPALIVE |
| FTP / FTPS | NOOP every 30 seconds for pooled idle command connections, serialized with all command/range operations; TCP SO_KEEPALIVE and Commons Net's bulk-transfer control keep-alive settings |
| SMB | Read-only share filesystem query every 30 seconds after successful share access; a fresh resource avoids cached metadata |
| WebDAV | Authenticated OPTIONS to the saved root every 30 seconds after a successful request; OkHttp HTTP/2 PING interval is also 30 seconds |

Signals carry no file writes and do not replay user operations. A denied or
unsupported heartbeat is logged as `network.keepalive.failed` and stops that
registration. A later real request may register it again. This is not an
unbounded background reconnect loop. Existing SFTP read recovery remains
responsible for exact-offset reconnect/resume; writes remain unreplayed.
Heartbeats do not count as SFTP file-byte progress, so a live SSH session with a
stalled file still reaches its configured inactivity deadline.

FTP's command channel is not thread-safe. Pooled commands and positional reads
hold the client lock, preventing a NOOP from consuming the transfer's final
reply. A dedicated retrieveFileStream/storeFileStream connection belongs to its
stream owner and has no competing periodic NOOP reader. Those streams retain TCP
keep-alive, but Commons Net's bulk-copy heartbeat feature does not apply to its
stream APIs. Servers enforcing short control-idle limits during stream transfers
can still disconnect; this implementation does not claim to fix that case.

SMB resource construction stays network-free. Heartbeats begin after successful
stat/list/open operations, not merely after constructing a URL. Server-root share
enumeration alone does not start a share query. Servers may disallow filesystem
queries independently of ordinary file reads; that stops its heartbeat without
retrying or altering user data.

WebDAV is request-based: OPTIONS/HTTP2 PING can keep a connection active, but do
not promise persistent authentication/session state or HTTP/1-specific PINGs.
Connection tests do not start a permanent OPTIONS registration. Successful use
of edited connection details replaces the saved heartbeat configuration.

Disconnecting/closing pools cancels their registrations. Provider close also
cancels WebDAV calls and disposes of its HTTP connection pool. Scheduled jobs are
process-owned daemon workers; no Android wake lock or persistent background
service is added. Android suspension/process death and a server/network outage
can still interrupt a connection. Failure recovery remains bounded and visible.

## Verification

Run the standalone build/tests in README. The generated loopback fixture also
checks idle encrypted SSH traffic, continued SFTP operation and the existing
TCP-drop/blackhole/changed-source recovery cases:

```sh
python3 scripts/test-sftp-reconnect.py -- :store-android:assembleDebug --max-workers=1 --console=plain
```

`FtpKeepAliveTest` runs an isolated generated loopback control server to verify
periodic NOOPs, command-lock serialization, dedicated-stream isolation and
shutdown. Scheduler tests cover repeated pulses, duplicate registration,
replacement during an old failure and close. Real SMB/WebDAV server heartbeat
acceptance and Android background lifecycle remain device/server checks.

Upstream contracts: [JSch Session](https://github.com/mwiede/jsch/blob/master/src/main/java/com/jcraft/jsch/Session.java),
[Commons Net FTPClient](https://commons.apache.org/proper/commons-net/apidocs/org/apache/commons/net/ftp/FTPClient.html),
[jcifs-ng](https://github.com/AgNO3/jcifs-ng), and
[OkHttp pingInterval](https://square.github.io/okhttp/4.x/okhttp/okhttp3/-ok-http-client/-builder/ping-interval/).

Executed on 2026-12-04: standalone test/assemble passed with 137 tests, zero
failures and one unrelated opt-in test skipped. The loopback SSH idle/reconnect
test ran with generated keys and files, as did both FTP control-server tests.
