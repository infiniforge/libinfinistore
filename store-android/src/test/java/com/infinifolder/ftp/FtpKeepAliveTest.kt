package com.infinifolder.ftp

import org.junit.Assert.*
import org.junit.Test
import java.io.Closeable
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.atomic.AtomicInteger

/** Minimal generated loopback control server; no external server, credentials or file writes. */
class FtpKeepAliveTest {
    private class Server:Closeable {
        val server=ServerSocket(0,8,java.net.InetAddress.getLoopbackAddress())
        val noops=AtomicInteger()
        private val sockets=java.util.concurrent.CopyOnWriteArrayList<Socket>()
        private val thread=Thread {
            while(!server.isClosed)try {
                val socket=server.accept();sockets.add(socket)
                Thread {
                    try {
                        val output=socket.getOutputStream().bufferedWriter()
                        fun reply(value:String){output.write(value+"\r\n");output.flush()}
                        reply("220 generated fixture")
                        socket.getInputStream().bufferedReader().forEachLine {line ->
                            reply(when(line.substringBefore(' ').uppercase()) {
                                "USER"->"331 password";"PASS"->"230 logged in";"TYPE","OPTS"->"200 ok"
                                "FEAT"->"211 no features";"SYST"->"215 UNIX Type: L8"
                                "NOOP"->{noops.incrementAndGet();"200 alive"}
                                else->"502 unsupported"
                            })
                        }
                    }catch(_:Exception){}finally {socket.close()}
                }.apply {isDaemon=true;start()}
            }catch(_:Exception){}
        }.apply {isDaemon=true;start()}
        override fun close(){server.close();sockets.forEach {it.close()};thread.join(1000)}
    }
    private fun await(test:()->Boolean) {
        val until=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(3)
        while(!test() && System.nanoTime()<until)Thread.sleep(10)
        assertTrue(test())
    }
    @Test fun idleControlConnectionSendsPeriodicNoopsAndStopsOnDisconnect() {
        Server().use {server ->
            FtpClientPool(keepAliveIntervalMs=30).use {pool ->
                val cfg=FtpConfig("fixture","generated","127.0.0.1",server.server.localPort,username="test")
                pool.getClient(cfg,FtpCredentials("test"));await {server.noops.get()>=3}
                pool.disconnect(cfg.id);Thread.sleep(80);val before=server.noops.get();Thread.sleep(100)
                assertEquals(before,server.noops.get())
            }
        }
    }
    @Test fun commandLockPreventsHeartbeatsFromConsumingTransferReplies() {
        Server().use {server ->
            FtpClientPool(keepAliveIntervalMs=30).use {pool ->
                val cfg=FtpConfig("fixture","generated","127.0.0.1",server.server.localPort,username="test")
                pool.withClient(cfg,FtpCredentials("test")) {
                    val before=server.noops.get();Thread.sleep(150);assertEquals(before,server.noops.get())
                }
                await {server.noops.get()>0}
                pool.disconnect(cfg.id)
                val client=pool.openTransferClient(cfg,FtpCredentials("test"))
                try {val before=server.noops.get();Thread.sleep(100);assertEquals(before,server.noops.get())}
                finally {client.disconnect()}
            }
        }
    }
}
