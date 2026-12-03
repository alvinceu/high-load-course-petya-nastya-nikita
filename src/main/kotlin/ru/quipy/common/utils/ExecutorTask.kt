package ru.quipy.common.utils

import org.slf4j.LoggerFactory

class ExecutorTask(private val block: () -> Unit) : Runnable {
    companion object {
        val logger = LoggerFactory.getLogger(ExecutorTask::class.java)
    }

    override fun run() {
        try {
            block()
        } catch (e: Exception) {
            logger.error("Executor task failed unexpectedly", e)
        }
    }
}
