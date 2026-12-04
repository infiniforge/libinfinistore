package com.infinifolder.network

import java.io.Closeable
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit

/** One cancellable, nonoverlapping heartbeat per live backend connection. Never replays user I/O. */
internal class ConnectionKeepAlive(private val intervalMillis: Long = 30_000) : Closeable {
    init { require(intervalMillis > 0) }
    private val executor = ScheduledThreadPoolExecutor(2,ThreadFactory {
        Thread(it,"StorageKeepAlive").apply { isDaemon=true }
    }).apply { removeOnCancelPolicy=true;setExecuteExistingDelayedTasksAfterShutdownPolicy(false) }
    private class Task { var future:java.util.concurrent.ScheduledFuture<*>?=null }
    private val tasks = mutableMapOf<String,Task>()
    private var closed=false
    @Synchronized fun watch(id:String,pulse:()->Unit) {
        if(closed || tasks.containsKey(id))return
        val task=Task();tasks[id]=task
        task.future=executor.scheduleWithFixedDelay({
            try { pulse() }
            catch(error:Exception) {
                com.infinifolder.storage.DiagnosticLog.record("network.keepalive.failed","connection=$id",error)
                synchronized(this) { if(tasks[id]===task)forget(id) }
                // A real request may retry/register again; no background reconnect loop.
            }
        },intervalMillis,intervalMillis,TimeUnit.MILLISECONDS)
    }
    @Synchronized fun forget(id:String) { tasks.remove(id)?.future?.cancel(false) }
    @Synchronized override fun close() {
        closed=true;tasks.values.forEach {it.future?.cancel(false)};tasks.clear();executor.shutdownNow()
    }
}
