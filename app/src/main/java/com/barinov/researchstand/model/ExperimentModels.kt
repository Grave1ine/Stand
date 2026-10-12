package com.barinov.researchstand.model

/**
 * Параметры серии из выпускной работы: зерно 20260826, параллелизм 3,
 * порционный сценарий из 24 частей с шагом 5 мс, проба интерфейса каждые 100 мс.
 * Числа записей и work factor взяты из калибровки стенда.
 */
object ExperimentConfig {
    const val SEED = 20260826L
    const val PARALLELISM = 3
    const val CHUNK_COUNT = 24
    const val CHUNK_OFFSET_MS = 5L
    const val PROBE_PERIOD_MS = 100L
    const val PROBE_MISS_MS = 1_000L
}

enum class StrategyId(val title: String) {
    THREAD_HANDLER("Thread + Handler"),
    EXECUTOR("ExecutorService"),
    COROUTINES("Kotlin Coroutines"),
    FLOW("Kotlin Flow"),
    MAIN_BLOCKING("Контроль: главный поток"),
}

enum class Scenario(val title: String, val paced: Boolean) {
    BATCH("Пакетная CPU-обработка", false),
    CHUNKED("Порционный поток, 24 части", true),
}

enum class LoadLevel(
    val title: String,
    val inputCount: Int,
    val workFactor: Int,
    val expectedOutput: Int,
) {
    SMALL("SMALL, 6 000 записей", 6_000, 18_937, 5_250),
    MEDIUM("MEDIUM, 15 000 записей", 15_000, 18_620, 13_125),
    LARGE("LARGE, 30 000 записей", 30_000, 19_933, 26_250),
}
