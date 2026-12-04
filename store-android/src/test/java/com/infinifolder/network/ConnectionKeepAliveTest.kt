package com.infinifolder.network

import org.junit.Assert.*
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class ConnectionKeepAliveTest {
    private fun await(latch:CountDownLatch)=assertTrue("Heartbeat deadline",latch.await(3,TimeUnit.SECONDS))
    @Test fun sendsRepeatedPulsesAndForgetStopsThem() {
        ConnectionKeepAlive(20).use { loop ->
            val count=AtomicInteger();val pulsed=CountDownLatch(3)
            loop.watch("a") {count.incrementAndGet();pulsed.countDown()}
            await(pulsed);loop.forget("a")
            Thread.sleep(50);val before=count.get();Thread.sleep(80);assertEquals(before,count.get())
        }
    }
    @Test fun duplicateRegistrationDoesNotReplaceOrOverlapPulse() {
        ConnectionKeepAlive(20).use {loop ->
            val entered=CountDownLatch(1);val release=CountDownLatch(1);val calls=AtomicInteger()
            loop.watch("a") {calls.incrementAndGet();entered.countDown();release.await(1,TimeUnit.SECONDS)}
            loop.watch("a") {fail("Duplicate registration")}
            await(entered);Thread.sleep(70);assertEquals(1,calls.get());loop.forget("a");release.countDown()
        }
    }
    @Test fun failureStopsOnlyItsOwnRegistration() {
        ConnectionKeepAlive(20).use {loop ->
            val entered=CountDownLatch(1);val release=CountDownLatch(1);val replaced=CountDownLatch(3)
            loop.watch("a") {entered.countDown();release.await(1,TimeUnit.SECONDS);throw java.io.IOException("synthetic disconnect")}
            await(entered);loop.forget("a");loop.watch("a") {replaced.countDown()};release.countDown();await(replaced)
        }
    }
    @Test fun closeStopsTasksAndRejectsLaterRegistrations() {
        val loop=ConnectionKeepAlive(20);loop.close();loop.watch("closed") {fail("Closed scheduler ran")};Thread.sleep(70)
    }
}
