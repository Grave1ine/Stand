package com.barinov.researchstand.strategy

import kotlinx.coroutines.ExperimentalCoroutinesApi

import android.os.SystemClock
import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.ProcessingCore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.flatMapMerge
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.coroutineContext

/**
 * Те же части идут потоком. Flow здесь конвейер поверх корутин:
 * источник, буфер, flatMapMerge с тем же пределом параллелизма и flowOn.
 */
@OptIn(ExperimentalCoroutinesApi::class)
class FlowStrategy(
    private val scope: CoroutineScope,
) : AsyncProcessingStrategy {
    override val id: StrategyId = StrategyId.FLOW

    override fun start(request: RunRequest, callback: (StrategyOutcome) -> Unit): RunningTask {
        val delivered = AtomicBoolean(false)
        val cookie = RunTrace.nextCookie()
        val job = scope.launch(Dispatchers.Default) {
            val startedNs = SystemClock.elapsedRealtimeNanos()
            RunTrace.beginAsync("ASYNC_RUN_FLOW", cookie)
            try {
                val parts = coroutineScope {
                    flow {
                        request.chunks.forEachIndexed { index, chunk ->
                            if (request.paced && index > 0) delay(ExperimentConfig.CHUNK_OFFSET_MS)
                            emit(chunk)
                        }
                    }
                        .buffer(request.chunks.size.coerceAtLeast(1))
                        .flatMapMerge(concurrency = request.parallelism) { chunk ->
                            flow {
                                val job = coroutineContext[Job]
                                emit(
                                    RunTrace.section("PROCESS_CHUNK") {
                                        ProcessingCore.prepare(chunk.records, request.workFactor) {
                                            job?.isActive == false
                                        }
                                    },
                                )
                            }.flowOn(Dispatchers.Default)
                        }
                        .buffer()
                        .toList()
                }
                val merged = RunTrace.section("MERGE_RESULT") { parts.flatten() }
                deliver(delivered, callback, StrategyOutcome.Success(merged, SystemClock.elapsedRealtimeNanos() - startedNs))
            } catch (error: kotlinx.coroutines.CancellationException) {
                deliver(delivered, callback, StrategyOutcome.Cancelled)
                throw error
            } catch (error: Throwable) {
                deliver(delivered, callback, StrategyOutcome.Failure(error.message ?: "ошибка Flow"))
            } finally {
                RunTrace.endAsync("ASYNC_RUN_FLOW", cookie)
            }
        }
        return RunningTask { job.cancel() }
    }
}
