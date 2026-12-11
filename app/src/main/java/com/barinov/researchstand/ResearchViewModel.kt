package com.barinov.researchstand

import android.app.Application
import android.widget.TextView
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.LiveData
import androidx.lifecycle.MutableLiveData
import androidx.lifecycle.viewModelScope
import com.barinov.researchstand.measure.ProbeStats
import com.barinov.researchstand.measure.UiProbeRecorder
import com.barinov.researchstand.measure.summarize
import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.LoadLevel
import com.barinov.researchstand.model.Scenario
import com.barinov.researchstand.model.StrategyId
import com.barinov.researchstand.processing.DatasetGenerator
import com.barinov.researchstand.processing.FinalResult
import com.barinov.researchstand.processing.ProcessingCore
import com.barinov.researchstand.strategy.CoroutineStrategy
import com.barinov.researchstand.strategy.ExecutorStrategy
import com.barinov.researchstand.strategy.FlowStrategy
import com.barinov.researchstand.strategy.MainBlockingStrategy
import com.barinov.researchstand.strategy.RunRequest
import com.barinov.researchstand.strategy.RunningTask
import com.barinov.researchstand.strategy.StrategyOutcome
import com.barinov.researchstand.strategy.ThreadHandlerStrategy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume

data class StandUiState(
    val running: Boolean = false,
    val phase: String = "Выберите стратегию, сценарий и нагрузку.",
    val report: String = "",
    val exportJson: String? = null,
)

class ResearchViewModel(application: Application) : AndroidViewModel(application) {
    private val _state = MutableLiveData(StandUiState())
    val state: LiveData<StandUiState> = _state
    private val probes = UiProbeRecorder()
    private var task: RunningTask? = null
    private var runJob: Job? = null
    private val cancelRequested = AtomicBoolean(false)

    fun attachMarker(view: TextView) {
        probes.attach(view)
    }

    fun start(strategyId: StrategyId, scenario: Scenario, load: LoadLevel) {
        if (_state.value?.running == true) return
        cancelRequested.set(false)
        runJob = viewModelScope.launch {
            try {
                _state.value = StandUiState(
                    running = true,
                    phase = "Готовлю набор и эталон. Это время в замер обработки не входит.",
                )
                val records = withContext(Dispatchers.Default) {
                    if (cancelRequested.get()) emptyList()
                    else DatasetGenerator.generate(load.inputCount)
                }
                if (abortIfCancelled()) return@launch
                val reference = withContext(Dispatchers.Default) {
                    ProcessingCore.reference(records, load.workFactor) { cancelRequested.get() }
                }
                if (abortIfCancelled()) return@launch
                val request = RunRequest(
                    chunks = DatasetGenerator.split(records),
                    workFactor = load.workFactor,
                    paced = scenario.paced,
                    parallelism = ExperimentConfig.PARALLELISM,
                )
                _state.value = StandUiState(
                    running = true,
                    phase = "Идёт обработка: ${strategyId.title}",
                )
                probes.start()
                val strategy = createStrategy(strategyId)
                val outcome = suspendCancellableCoroutine { continuation ->
                    val running = strategy.start(request) { result ->
                        if (continuation.isActive) continuation.resume(result)
                    }
                    task = running
                    continuation.invokeOnCancellation { running.cancel() }
                    if (cancelRequested.get()) running.cancel()
                }
                task = null
                val samples = probes.stop()
                if (abortIfCancelled()) return@launch
                val stats = summarize(samples)
                val state = when (outcome) {
                    is StrategyOutcome.Cancelled -> cancelledState()
                    is StrategyOutcome.Failure -> StandUiState(
                        running = false,
                        phase = "Сбой: ${outcome.message}",
                        report = formatStats(stats),
                    )
                    is StrategyOutcome.Success -> {
                        val actual = withContext(Dispatchers.Default) {
                            ProcessingCore.finalize(outcome.records)
                        }
                        if (abortIfCancelled()) return@launch
                        val report = buildReport(
                            strategyId, scenario, load, reference, actual, outcome.elapsedNs, stats,
                        )
                        StandUiState(
                            running = false,
                            phase = if (report.correct) "Готово, результат совпал с эталоном" else "Готово, результат не совпал с эталоном",
                            report = report.text,
                            exportJson = report.json,
                        )
                    }
                }
                if (!cancelRequested.get()) _state.value = state
            } catch (_: CancellationException) {
                probes.stop()
                task = null
                _state.value = cancelledState()
            }
        }
    }

    fun cancel() {
        cancelRequested.set(true)
        task?.cancel()
        runJob?.cancel()
        probes.stop()
        task = null
        _state.value = cancelledState()
    }

    private fun abortIfCancelled(): Boolean {
        if (!cancelRequested.get()) return false
        probes.stop()
        task = null
        _state.value = cancelledState()
        return true
    }

    private fun cancelledState() = StandUiState(
        running = false,
        phase = "Запуск отменён",
        report = "",
        exportJson = null,
    )

    private fun createStrategy(id: StrategyId) = when (id) {
        StrategyId.THREAD_HANDLER -> ThreadHandlerStrategy()
        StrategyId.EXECUTOR -> ExecutorStrategy()
        StrategyId.COROUTINES -> CoroutineStrategy(viewModelScope)
        StrategyId.FLOW -> FlowStrategy(viewModelScope)
        StrategyId.MAIN_BLOCKING -> MainBlockingStrategy()
    }
}

private data class BuiltReport(
    val correct: Boolean,
    val text: String,
    val json: String,
)

private fun buildReport(
    strategy: StrategyId,
    scenario: Scenario,
    load: LoadLevel,
    reference: FinalResult,
    actual: FinalResult,
    elapsedNs: Long,
    stats: ProbeStats,
): BuiltReport {
    val processingMs = elapsedNs / 1_000_000.0
    val throughput = if (processingMs <= 0.0) 0.0 else actual.count / (processingMs / 1_000.0)
    val correct = actual.count == reference.count &&
        actual.sum == reference.sum &&
        actual.sha256 == reference.sha256
    val text = buildString {
        appendLine(if (correct) "Корректность: совпало с эталоном" else "Корректность: расхождение с эталоном")
        appendLine("Стратегия: ${strategy.title}")
        appendLine("Сценарий: ${scenario.title}")
        appendLine("Нагрузка: ${load.title}, work factor ${load.workFactor}")
        appendLine("Записей: ${actual.count} (эталон ${reference.count})")
        appendLine("Сумма: ${actual.sum}")
        appendLine("SHA-256: ${actual.sha256}")
        appendLine("Время обработки: ${ms(processingMs)} мс")
        appendLine("Пропускная способность: ${ms(throughput)} зап/с")
        appendLine()
        appendLine(formatStats(stats))
        appendLine()
        appendLine("Отклик — от постановки пробы в очередь главного потока до ближайшей отрисовки. Пропуск числом не заменяется.")
    }
    val json = JSONObject()
        .put("strategy", strategy.name)
        .put("scenario", scenario.name)
        .put("load", load.name)
        .put("seed", ExperimentConfig.SEED)
        .put("parallelism", ExperimentConfig.PARALLELISM)
        .put("workFactor", load.workFactor)
        .put("correct", correct)
        .put("count", actual.count)
        .put("expectedCount", reference.count)
        .put("sum", actual.sum)
        .put("sha256", actual.sha256)
        .put("processingMs", processingMs)
        .put("recordsPerSecond", throughput)
        .put("probes", stats.count)
        .put("missed", stats.missed)
        .put("meanResponseMs", stats.meanResponseMs ?: JSONObject.NULL)
        .put("p95ResponseMs", stats.p95ResponseMs ?: JSONObject.NULL)
        .put("meanQueueMs", stats.meanQueueMs ?: JSONObject.NULL)
        .put("meanDrawMs", stats.meanDrawMs ?: JSONObject.NULL)
        .toString(2)
    return BuiltReport(correct, text.trimEnd(), json)
}

private fun formatStats(stats: ProbeStats): String = buildString {
    val probes = when (stats.count) {
        0 -> "нет"
        1 -> "0"
        else -> "0–${stats.count - 1}"
    }
    appendLine("Пробы UI: $probes, пропусков: ${stats.missed}")
    appendLine("Средний отклик: ${stats.meanResponseMs?.let { "${ms(it)} мс" } ?: "нет состоявшихся проб"}")
    appendLine("P95 отклика: ${stats.p95ResponseMs?.let { "${ms(it)} мс" } ?: "—"}")
    appendLine("Средняя задержка очереди: ${stats.meanQueueMs?.let { "${ms(it)} мс" } ?: "—"}")
    appendLine("Средняя задержка отрисовки: ${stats.meanDrawMs?.let { "${ms(it)} мс" } ?: "—"}")
}.trimEnd()

private fun ms(value: Double): String = String.format(Locale("ru", "RU"), "%.2f", value)
