package com.infinifolder.sftp

import com.infinifolder.archive.RecoveryCancellation
import java.io.EOFException
import java.io.IOException
import java.io.InputStream

/** Counts only bytes delivered to the caller, so a failed read can be repeated at the exact offset. */
internal class ResumingSftpInput(
    private val open: (position: Long, reconnect: Boolean) -> InputStream,
    private val recoverable: (Exception) -> Boolean,
    private val expectedLength: () -> Long?,
) : InputStream() {
    private var input: InputStream? = null
    private var position = 0L
    private var closed = false
    init { attempt { } }

    private fun <T> attempt(action: (InputStream) -> T): T {
        var retries = 0
        var previous: Exception? = null
        while (true) {
            RecoveryCancellation.check()
            if (closed) throw IOException("SFTP reader is closed")
            try {
                val current = input ?: open(position, retries > 0).also { input = it }
                return action(current)
            } catch (error: Exception) {
                RecoveryCancellation.check()
                val interrupted = generateSequence(error as Throwable) { it.cause }.any {
                    it is java.io.InterruptedIOException && it !is java.net.SocketTimeoutException || it is InterruptedException
                }
                if (interrupted || !recoverable(error) || retries >= 2) {
                    previous?.takeUnless { it === error }?.let(error::addSuppressed)
                    throw error
                }
                previous = error
                input?.let { runCatching { it.close() } }
                input = null
                retries++
            }
        }
    }

    override fun read(): Int {
        val byte = ByteArray(1)
        return if (read(byte, 0, 1) < 0) -1 else byte[0].toInt() and 255
    }
    override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
        if (offset < 0 || length < 0 || offset > buffer.size - length) throw IndexOutOfBoundsException()
        if (closed) throw IOException("SFTP reader is closed")
        if (length == 0) return 0
        val count = attempt { stream ->
            stream.read(buffer, offset, length).also { n ->
                if (n < 0 && expectedLength()?.let { position < it } == true)
                    throw EOFException("SFTP stream ended before its declared length at $position")
            }
        }
        if (count > 0) position += count
        return count
    }
    override fun skip(count: Long): Long {
        if (count <= 0) return 0
        val scratch = ByteArray(minOf(count, 8192).toInt())
        var skipped = 0L
        while (skipped < count) {
            val n = read(scratch, 0, minOf(scratch.size.toLong(), count - skipped).toInt())
            if (n < 0) break
            if (n == 0) throw IOException("SFTP skip made no progress")
            skipped += n
        }
        return skipped
    }
    override fun available(): Int = if (closed) 0 else input?.available() ?: 0
    override fun close() {
        if (closed) return
        closed = true
        try { input?.close() } finally { input = null }
    }
}
