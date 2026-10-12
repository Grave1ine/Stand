package com.barinov.researchstand.strategy

import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.ProcessingCore
import com.barinov.researchstand.processing.ProcessedRecord
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * На каждую часть создаётся поток. Одновременно считаются не больше
 * [RunRequest.parallelism] частей. Готовый список уходит на главный Looper через Handler.
 */
class ThreadHandlerStrategy : AsyncProcessingStrategy {
    override val id: StrategyId = StrategyId.THREAD_HANDLER

    override fun start(request: RunRequest, callback: (StrategyOutcome) -> Unit): RunningTask {
        val cancelled = AtomicBoolean(false)
        val delivered = AtomicBoolean(false)
        val error = AtomicReference<Throwable>(null)
        val handler = Handler(Looper.getMainLooper())
        val gate = Semaphore(request.parallelism)
        val results = arrayOfNulls<List<ProcessedRecord>>(request.chunks.size)
        val latch = CountDownLatch(request.chunks.size)
        val cookie = RunTrace.nextCookie()
        val startedNs = SystemClock.elapsedRealtimeNanos()
        val originMs = SystemClock.elapsedRealtime()
        RunTrace.beginAsync("ASYNC_RUN_THREAD_HANDLER", cookie)

        fun deliver(outcome: StrategyOutcome) {
            if (!delivered.compareAndSet(false, true)) return
            RunTrace.endAsync("ASYNC_RUN_THREAD_HANDLER", cookie)
            handler.post { callback(outcome) }
        }

        val threads = ArrayList<Thread>(request.chunks.size + 1)
        request.chunks.forEachIndexed { index, chunk ->
            val worker = Thread({
                try {
                    val releaseAt = originMs + if (request.paced) index * ExperimentConfig.CHUNK_OFFSET_MS else 0L
                    while (!cancelled.get()) {
                        val waitMs = releaseAt - SystemClock.elapsedRealtime()
                        if (waitMs <= 0L) break
                        Thread.sleep(minOf(waitMs, 50L))
                    }
                    if (cancelled.get()) return@Thread
                    gate.acquire()
                    try {
                        if (!cancelled.get()) {
                            results[index] = RunTrace.section("PROCESS_CHUNK") {
                                ProcessingCore.prepare(chunk.records, request.workFactor) { cancelled.get() }
                            }
                        }
                    } finally {
                        gate.release()
                    }
                } catch (_: InterruptedException) {
                    cancelled.set(true)
                } catch (throwable: Throwable) {
                    error.compareAndSet(null, throwable)
                } finally {
                    latch.countDown()
                }
            }, "research-thread-$index")
            threads += worker
            worker.start()
        }

        val waiter = Thread({
            try {
                latch.await()
                val failure = error.get()
                val outcome = when {
                    failure != null -> StrategyOutcome.Failure(failure.message ?: "ошибка потока")
                    cancelled.get() || results.any { it == null } -> StrategyOutcome.Cancelled
                    else -> {
                        val merged = RunTrace.section("MERGE_RESULT") {
                            results.map { checkNotNull(it) }.flatten()
                        }
                        StrategyOutcome.Success(merged, SystemClock.elapsedRealtimeNanos() - startedNs)
                    }
                }
                deliver(outcome)
            } catch (_: InterruptedException) {
                deliver(StrategyOutcome.Cancelled)
            }
        }, "research-waiter")
        threads += waiter
        waiter.start()

        return RunningTask {
            cancelled.set(true)
            threads.forEach { it.interrupt() }
        }
    }
}
