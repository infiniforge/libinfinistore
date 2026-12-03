package com.infinifolder.sftp

import org.junit.Assert.*
import org.junit.Test
import java.io.*
import java.net.SocketException
import java.net.SocketTimeoutException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class ResumingSftpInputTest {
    @Test fun lostReadResumesAfterDeliveredBytesWithoutDuplicationOrSkipping() {
        val bytes = ByteArray(1000) { (it * 31).toByte() }
        val positions = mutableListOf<Long>()
        var closed = 0
        val stream = ResumingSftpInput({ position, retry ->
            positions += position
            assertEquals(positions.size > 1, retry)
            if (!retry) object : InputStream() {
                var reads = 0
                override fun read(): Int = error("bulk only")
                override fun read(b:ByteArray, off:Int, len:Int):Int {
                    if (reads++ == 0) { bytes.copyInto(b,off,0,17);return 17 }
                    b[off] = 0 // A failed read may have touched the caller's buffer.
                    throw EOFException("Connection lost")
                }
                override fun close() { closed++ }
            } else object : ByteArrayInputStream(bytes, position.toInt(), bytes.size - position.toInt()) {
                override fun close() { closed++ }
            }
        }, { it is EOFException }, { bytes.size.toLong() })
        assertArrayEquals(bytes, stream.use { it.readBytes() })
        assertEquals(listOf(0L,17L), positions)
        assertEquals(2, closed)
    }

    @Test fun boundedReconnectAndSemanticErrorsAreNotRetried() {
        var opens = 0
        assertThrows(SocketException::class.java) {
            ResumingSftpInput({_,_->opens++;throw SocketException("Connection reset")}, {it is SocketException}, {1})
        }
        assertEquals(3,opens)
        opens=0
        assertThrows(FileNotFoundException::class.java) {
            ResumingSftpInput({_,_->opens++;throw FileNotFoundException("Permission denied")}, {it is SocketException}, {1})
        }
        assertEquals(1,opens)
    }

    @Test fun unexpectedEofIsNotReportedAsSuccessfulTruncation() {
        var opens=0
        val stream=ResumingSftpInput({at,_->opens++;ByteArrayInputStream(if(at==0L)byteArrayOf(1) else byteArrayOf())}, {it is EOFException}, {10})
        stream.use {
            assertEquals(1,it.read())
            assertThrows(EOFException::class.java) {it.readBytes()}
        }
        assertEquals(3,opens)
    }

    @Test fun skipUsesTheSameCursorAndClosedReaderNeverReopens() {
        val bytes=ByteArray(32) {it.toByte()};var opens=0
        val stream=ResumingSftpInput({at,_->opens++;ByteArrayInputStream(bytes,at.toInt(),bytes.size-at.toInt())},{false},{32})
        assertEquals(12,stream.skip(12));assertEquals(12,stream.read());stream.close()
        assertThrows(IOException::class.java) {stream.read()};assertEquals(1,opens)
    }

    @Test fun cancellationNeverReconnects() {
        var opens=0
        try {
            Thread.currentThread().interrupt()
            assertThrows(InterruptedIOException::class.java) {ResumingSftpInput({_,_->opens++;ByteArrayInputStream(byteArrayOf())},{true},{0})}
            assertEquals(0,opens)
        } finally {Thread.interrupted()}
    }

    @Test fun inactivityGuardHonorsConfiguredTimeout() {
        val disconnected=CountDownLatch(1)
        val started=System.nanoTime()
        SftpIoGuard(1) {disconnected.countDown()}.use {guard ->
            assertThrows(SocketTimeoutException::class.java) {
                guard.call("stalled fixture") {
                    check(disconnected.await(4,TimeUnit.SECONDS))
                    throw IOException("Connection closed by watchdog")
                }
            }
        }
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started)<3500)
    }
}
