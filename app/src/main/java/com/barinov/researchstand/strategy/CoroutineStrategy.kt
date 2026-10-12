package com.barinov.researchstand.strategy

import android.os.SystemClock
import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.ProcessingCore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicBoolean

/** Части считаются через async/awaitAll. Параллелизм ограничивает диспетчер, не тип данных. */
class CoroutineStrategy(
    private val scope: CoroutineScope,
) : AsyncProcessingStrategy {
    override val id: StrategyId = StrategyId.COROUTINES

    override fun start(request: RunRequest, callback: (StrategyOutcome) -> Unit): RunningTask {
        val delivered = AtomicBoolean(false)
        val cookie = RunTrace.nextCookie()
        val job = scope.launch(Dispatchers.Default) {
            val startedNs = SystemClock.elapsedRealtimeNanos()
            val originMs = SystemClock.elapsedRealtime()
            RunTrace.beginAsync("ASYNC_RUN_COROUTINES", cookie)
            try {
                val worker = Dispatchers.Default.limitedParallelism(request.parallelism)
                val parts = coroutineScope {
                    request.chunks.mapIndexed { index, chunk ->
                        async(Dispatchers.Default) {
                            val releaseAt = originMs +
                                if (request.paced) index * ExperimentConfig.CHUNK_OFFSET_MS else 0L
                            val waitMs = releaseAt - SystemClock.elapsedRealtime()
                            if (waitMs > 0) delay(waitMs)
                            withContext(worker) {
                                RunTrace.section("PROCESS_CHUNK") {
                                    ProcessingCore.prepare(chunk.records, request.workFactor) { !isActive }
                                }
                            }
                        }
                    }.awaitAll()
                }
                val merged = RunTrace.section("MERGE_RESULT") { parts.flatten() }
                deliver(delivered, callback, StrategyOutcome.Success(merged, SystemClock.elapsedRealtimeNanos() - startedNs))
            } catch (error: kotlinx.coroutines.CancellationException) {
                deliver(delivered, callback, StrategyOutcome.Cancelled)
                throw error
            } catch (error: Throwable) {
                deliver(delivered, callback, StrategyOutcome.Failure(error.message ?: "ошибка корутин"))
            } finally {
                RunTrace.endAsync("ASYNC_RUN_COROUTINES", cookie)
            }
        }
        return RunningTask { job.cancel() }
    }
}

internal suspend fun deliver(
    delivered: AtomicBoolean,
    callback: (StrategyOutcome) -> Unit,
    outcome: StrategyOutcome,
) {
    if (!delivered.compareAndSet(false, true)) return
    withContext(Dispatchers.Main) { callback(outcome) }
}
