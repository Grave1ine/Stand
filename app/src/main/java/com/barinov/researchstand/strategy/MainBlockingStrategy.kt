package com.barinov.researchstand.strategy

import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.ProcessingCore
import java.util.concurrent.atomic.AtomicBoolean

/** Отрицательный контроль: тот же расчёт специально выполняется на главном потоке. */
class MainBlockingStrategy : AsyncProcessingStrategy {
    override val id: StrategyId = StrategyId.MAIN_BLOCKING

    override fun start(request: RunRequest, callback: (StrategyOutcome) -> Unit): RunningTask {
        val cancelled = AtomicBoolean(false)
        val handler = Handler(Looper.getMainLooper())
        val work = Runnable {
            val cookie = RunTrace.nextCookie()
            val startedNs = SystemClock.elapsedRealtimeNanos()
            RunTrace.beginAsync("ASYNC_RUN_MAIN_BLOCKING", cookie)
            try {
                val merged = ArrayList<com.barinov.researchstand.processing.ProcessedRecord>()
                for ((index, chunk) in request.chunks.withIndex()) {
                    if (cancelled.get()) {
                        callback(StrategyOutcome.Cancelled)
                        return@Runnable
                    }
                    if (request.paced && index > 0) Thread.sleep(ExperimentConfig.CHUNK_OFFSET_MS)
                    merged += RunTrace.section("PROCESS_CHUNK") {
                        ProcessingCore.prepare(chunk.records, request.workFactor) { cancelled.get() }
                    }
                }
                if (cancelled.get()) {
                    callback(StrategyOutcome.Cancelled)
                } else {
                    val records = RunTrace.section("MERGE_RESULT") { merged.toList() }
                    callback(StrategyOutcome.Success(records, SystemClock.elapsedRealtimeNanos() - startedNs))
                }
            } catch (error: Throwable) {
                callback(StrategyOutcome.Failure(error.message ?: "ошибка контроля"))
            } finally {
                RunTrace.endAsync("ASYNC_RUN_MAIN_BLOCKING", cookie)
            }
        }
        handler.post(work)
        return RunningTask { cancelled.set(true) }
    }
}
