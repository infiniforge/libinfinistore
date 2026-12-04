package com.infinifolder.sftp

import org.junit.Assert.*
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.io.*
import java.util.UUID

/** Real loopback OpenSSH with a fault-injecting TCP proxy; never uses personal credentials/media. */
class SftpReconnectIntegrationTest {
    @Test fun readsReconnectAndResumeAcrossDroppedConnections() {
        val directory=System.getenv("INFINISTORE_RECONNECT_FIXTURE")
        assumeTrue("Run scripts/test-sftp-reconnect.py for the generated local fixture", directory!=null)
        val root=File(directory!!)
        val expected=File(root,"source.bin").readBytes()
        val config=SftpConfig(UUID.randomUUID().toString(),"Loopback fixture","127.0.0.1",
            File(root,"port").readText().trim().toInt(),File(root,"user").readText().trim(),timeoutSeconds=2)
        val credentials=SftpCredentials(SftpAuthType.KEY_CERT,privateKey=File(root,"client-key").readText())
        fun disconnect() {File(root,"drop").writeText("drop")}
        fun events()=File(root,"connections").readLines().size
        SftpClientPool(200).use {idle ->
            idle.withChannel(config,credentials) { it.stat(File(root,"source.bin").absolutePath) }
            Thread.sleep(100)
            val before=File(root,"traffic").readLines().size
            Thread.sleep(900)
            assertTrue("Idle SSH must emit keep-alive traffic",File(root,"traffic").readLines().size>before)
            idle.withChannel(config,credentials) { assertEquals(expected.size.toLong(),it.stat(File(root,"source.bin").absolutePath).size) }
        }
        SftpClientPool().use {pool ->
            pool.openStream(config,credentials,File(root,"source.bin").absolutePath).use {input ->
                val prefix=ByteArray(65536);var n=0
                while(n<prefix.size) {val r=input.read(prefix,n,prefix.size-n);check(r>0);n+=r}
                assertArrayEquals(expected.copyOf(prefix.size),prefix)
                val before=events();disconnect()
                val rest=input.readBytes()
                assertArrayEquals(expected.copyOfRange(prefix.size,expected.size),rest)
                assertTrue("Stream recovery must establish a new SSH connection",events()>before)
            }
            pool.openStream(config,credentials,File(root,"source.bin").absolutePath).use {input ->
                val prefix=ByteArray(65536);var n=0
                while(n<prefix.size) {val r=input.read(prefix,n,prefix.size-n);check(r>0);n+=r}
                val before=events();val started=System.nanoTime();File(root,"stall").writeText("stall")
                assertArrayEquals(expected.copyOfRange(prefix.size,expected.size),input.readBytes())
                assertTrue("Stalled stream must reconnect",events()>before)
                assertTrue("Stream inactivity must be bounded",java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-started)<15000)
            }
            SftpBlockDevice(pool,config,credentials,File(root,"source.bin").absolutePath).use {device ->
                val first=ByteArray(32768);assertEquals(first.size,device.readAt(0,first,0,first.size))
                val before=events();disconnect()
                val at=1024*1024L;val bytes=ByteArray(262144)
                assertEquals(bytes.size,device.readAt(at,bytes,0,bytes.size))
                assertArrayEquals(expected.copyOfRange(at.toInt(),at.toInt()+bytes.size),bytes)
                assertTrue("Range recovery must establish a new SSH connection",events()>before)
                val stalledBefore=events();val stalledAt=System.nanoTime();File(root,"stall").writeText("stall")
                assertEquals(bytes.size,device.readAt(at,bytes,0,bytes.size))
                assertArrayEquals(expected.copyOfRange(at.toInt(),at.toInt()+bytes.size),bytes)
                assertTrue("Stalled range must reconnect",events()>stalledBefore)
                assertTrue("Range inactivity must be bounded",java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime()-stalledAt)<15000)
                // Existing devices retain the original file identity across a new connection.
                val changing=File(root,"changing.bin");changing.writeBytes(expected)
                SftpBlockDevice(pool,config,credentials,changing.absolutePath).use {changed ->
                    assertEquals(first.size,changed.readAt(0,first,0,first.size))
                    changing.appendBytes(byteArrayOf(1));disconnect()
                    assertThrows(IOException::class.java) {changed.readAt(at,bytes,0,bytes.size)}
                }
            }
            val changing=File(root,"changing.bin");changing.writeBytes(expected)
            pool.openStream(config,credentials,changing.absolutePath).use {input ->
                val first=ByteArray(65536);check(input.read(first)>0)
                changing.appendBytes(byteArrayOf(1));disconnect()
                val error=assertThrows(IOException::class.java) {input.readBytes()}
                assertTrue(error.message.orEmpty().contains("source changed"))
            }
        }
    }
}
