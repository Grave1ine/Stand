package com.barinov.researchstand.strategy

import android.os.Build
import android.os.Trace
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.Chunk
import com.barinov.researchstand.processing.ProcessedRecord
import java.util.concurrent.atomic.AtomicInteger

data class RunRequest(
    val chunks: List<Chunk>,
    val workFactor: Int,
    val paced: Boolean,
    val parallelism: Int,
)

sealed class StrategyOutcome {
    data class Success(
        val records: List<ProcessedRecord>,
        val elapsedNs: Long,
    ) : StrategyOutcome()

    data class Failure(val message: String) : StrategyOutcome()

    data object Cancelled : StrategyOutcome()
}

fun interface RunningTask {
    fun cancel()
}

interface AsyncProcessingStrategy {
    val id: StrategyId
    fun start(request: RunRequest, callback: (StrategyOutcome) -> Unit): RunningTask
}

internal object RunTrace {
    private val cookies = AtomicInteger()

    fun nextCookie(): Int = cookies.incrementAndGet()

    fun beginAsync(name: String, cookie: Int) {
        if (Build.VERSION.SDK_INT >= 29) Trace.beginAsyncSection(name, cookie)
    }

    fun endAsync(name: String, cookie: Int) {
        if (Build.VERSION.SDK_INT >= 29) Trace.endAsyncSection(name, cookie)
    }

    inline fun <T> section(name: String, block: () -> T): T {
        Trace.beginSection(name)
        try {
            return block()
        } finally {
            Trace.endSection()
        }
    }
}
