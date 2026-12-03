package ru.quipy.common.utils

import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicInteger

class NamedThreadFactory(
    private val prefix: String,
    private val stackSize: Long = 0L,
) : ThreadFactory {
    private val sequence = AtomicInteger(1)

    override fun newThread(r: Runnable): Thread {
        val seq = sequence.getAndIncrement()
        val thread = Thread(null, r, prefix + (if (seq > 1) "-$seq" else ""), stackSize)
        thread.isDaemon = true
        return thread
    }
}
