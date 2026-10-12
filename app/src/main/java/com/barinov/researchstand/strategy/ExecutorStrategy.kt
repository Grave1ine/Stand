package com.barinov.researchstand.strategy

import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.ProcessingCore
import com.barinov.researchstand.processing.ProcessedRecord
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.atomic.AtomicBoolean

/** Фиксированный пул из трёх потоков. Подача частей не занимает рабочий поток пула. */
class ExecutorStrategy : AsyncProcessingStrategy {
    override val id: StrategyId = StrategyId.EXECUTOR

    override fun start(request: RunRequest, callback: (StrategyOutcome) -> Unit): RunningTask {
        val pool = Executors.newFixedThreadPool(request.parallelism) { runnable ->
            Thread(runnable, "research-executor")
        }
        val cancelled = AtomicBoolean(false)
        val delivered = AtomicBoolean(false)
        val handler = Handler(Looper.getMainLooper())
        val cookie = RunTrace.nextCookie()
        val startedNs = SystemClock.elapsedRealtimeNanos()
        RunTrace.beginAsync("ASYNC_RUN_EXECUTOR", cookie)

        fun deliver(outcome: StrategyOutcome) {
            if (!delivered.compareAndSet(false, true)) return
            pool.shutdownNow()
            RunTrace.endAsync("ASYNC_RUN_EXECUTOR", cookie)
            handler.post { callback(outcome) }
        }

        val feeder = Thread({
            val futures = ArrayList<Future<List<ProcessedRecord>>>(request.chunks.size)
            try {
                for ((index, chunk) in request.chunks.withIndex()) {
                    if (cancelled.get()) break
                    if (request.paced && index > 0) Thread.sleep(ExperimentConfig.CHUNK_OFFSET_MS)
                    if (cancelled.get()) break
                    futures += pool.submit<List<ProcessedRecord>> {
                        RunTrace.section("PROCESS_CHUNK") {
                            ProcessingCore.prepare(chunk.records, request.workFactor) { cancelled.get() }
                        }
                    }
                }
                val merged = ArrayList<ProcessedRecord>()
                for (future in futures) merged += future.get()
                if (cancelled.get()) {
                    deliver(StrategyOutcome.Cancelled)
                } else {
                    RunTrace.section("MERGE_RESULT") { }
                    deliver(
                        StrategyOutcome.Success(
                            merged,
                            SystemClock.elapsedRealtimeNanos() - startedNs,
                        ),
                    )
                }
            } catch (_: InterruptedException) {
                deliver(StrategyOutcome.Cancelled)
            } catch (throwable: Throwable) {
                if (cancelled.get()) deliver(StrategyOutcome.Cancelled)
                else deliver(StrategyOutcome.Failure(throwable.message ?: "ошибка пула"))
            }
        }, "research-executor-feeder")
        feeder.start()

        return RunningTask {
            cancelled.set(true)
            feeder.interrupt()
            pool.shutdownNow()
        }
    }
}
