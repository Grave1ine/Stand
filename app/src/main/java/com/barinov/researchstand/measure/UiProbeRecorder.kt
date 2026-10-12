package com.barinov.researchstand.measure

import android.os.Handler
import android.os.Looper
import android.os.SystemClock
import android.view.ViewTreeObserver
import android.widget.TextView
import com.barinov.researchstand.R
import com.barinov.researchstand.model.ExperimentConfig
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.lang.ref.WeakReference
import kotlin.math.ceil

class ProbeSample(
    val tPlanned: Long,
    val tPosted: Long,
) {
    @Volatile var tMain: Long = 0L
    @Volatile var tDraw: Long = 0L
    @Volatile var missed: Boolean = false

    val responseMs: Double?
        get() = if (missed || tDraw == 0L) null else nanosToMs(tDraw - tPosted)

    val queueMs: Double?
        get() = if (missed || tMain == 0L) null else nanosToMs(tMain - tPosted)

    val drawMs: Double?
        get() = if (missed || tDraw == 0L || tMain == 0L) null else nanosToMs(tDraw - tMain)
}

data class ProbeStats(
    val count: Int,
    val missed: Int,
    val meanResponseMs: Double?,
    val p95ResponseMs: Double?,
    val meanQueueMs: Double?,
    val meanDrawMs: Double?,
)

/**
 * Каждые 100 мс ставит задачу в очередь главного потока, меняет маркер
 * и ждёт ближайший OnDraw. Если отрисовки нет 1000 мс, проба пропускается
 * и в среднее не подставляется.
 */
class UiProbeRecorder {
    private val mainHandler = Handler(Looper.getMainLooper())
    private val scheduler = Executors.newSingleThreadScheduledExecutor { runnable ->
        Thread(runnable, "ui-probe").apply { isDaemon = true }
    }
    private val samples = CopyOnWriteArrayList<ProbeSample>()
    private val timeouts = CopyOnWriteArrayList<ScheduledFuture<*>>()
    private var marker = WeakReference<TextView>(null)
    private var periodic: ScheduledFuture<*>? = null
    private val running = AtomicBoolean(false)
    private val tick = AtomicInteger()

    fun attach(view: TextView) {
        marker = WeakReference(view)
    }

    fun start() {
        if (!running.compareAndSet(false, true)) return
        samples.clear()
        timeouts.clear()
        tick.set(0)
        periodic = scheduler.scheduleAtFixedRate(
            { if (running.get()) postProbe() },
            0,
            ExperimentConfig.PROBE_PERIOD_MS,
            TimeUnit.MILLISECONDS,
        )
    }

    fun stop(): List<ProbeSample> {
        running.set(false)
        periodic?.cancel(false)
        timeouts.forEach { it.cancel(false) }
        timeouts.clear()
        return samples.toList()
    }

    private fun postProbe() {
        val planned = SystemClock.elapsedRealtimeNanos()
        val sample = ProbeSample(tPlanned = planned, tPosted = SystemClock.elapsedRealtimeNanos())
        samples.add(sample)
        mainHandler.post {
            if (!running.get()) return@post
            val view = marker.get()
            sample.tMain = SystemClock.elapsedRealtimeNanos()
            if (view == null || !view.isAttachedToWindow) {
                sample.missed = true
                return@post
            }
            val number = tick.getAndIncrement()
            view.setBackgroundColor(view.context.getColor(if (number % 2 == 0) R.color.probe_on else R.color.probe_off))
            view.text = number.toString()
            val observer = view.viewTreeObserver
            val listener = object : ViewTreeObserver.OnDrawListener {
                override fun onDraw() {
                    if (sample.tDraw == 0L && !sample.missed) {
                        sample.tDraw = SystemClock.elapsedRealtimeNanos()
                    }
                    view.post {
                        if (observer.isAlive) observer.removeOnDrawListener(this)
                    }
                }
            }
            if (observer.isAlive) observer.addOnDrawListener(listener)
            val timeout = scheduler.schedule({
                if (sample.tDraw == 0L) sample.missed = true
                mainHandler.post {
                    if (observer.isAlive) observer.removeOnDrawListener(listener)
                }
            }, ExperimentConfig.PROBE_MISS_MS, TimeUnit.MILLISECONDS)
            timeouts.add(timeout)
        }
    }
}

fun summarize(samples: List<ProbeSample>): ProbeStats {
    val answered = samples.filter { it.responseMs != null }
    return ProbeStats(
        count = samples.size,
        missed = samples.count { it.missed },
        meanResponseMs = answered.mapNotNull { it.responseMs }.averageOrNull(),
        p95ResponseMs = percentile95(answered.mapNotNull { it.responseMs }),
        meanQueueMs = answered.mapNotNull { it.queueMs }.averageOrNull(),
        meanDrawMs = answered.mapNotNull { it.drawMs }.averageOrNull(),
    )
}

private fun nanosToMs(value: Long): Double = value / 1_000_000.0

private fun List<Double>.averageOrNull(): Double? = if (isEmpty()) null else average()

private fun percentile95(values: List<Double>): Double? {
    if (values.isEmpty()) return null
    val sorted = values.sorted()
    val index = ceil(sorted.size * 0.95).toInt() - 1
    return sorted[index.coerceIn(0, sorted.lastIndex)]
}
