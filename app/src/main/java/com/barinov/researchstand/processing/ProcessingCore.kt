package com.barinov.researchstand.processing

import java.security.MessageDigest
import java.text.Normalizer

data class ProcessedRecord(
    val id: Int,
    val normalized: String,
    val score: Long,
    val groupKey: String,
)

data class FinalResult(
    val count: Int,
    val sum: Long,
    val sha256: String,
)

/**
 * Общее ядро, одинаковое для всех стратегий.
 *
 * Шаги те же, что в описании стенда: проверка, фильтр, NFKC, целочисленное
 * преобразование, группировка, сортировка, агрегаты и SHA-256.
 * Фильтр оставляет 7/8 записей, поэтому на калибровочных размерах 6000,
 * 15000 и 30000 получается 5250, 13125 и 26250. Исходного проекта в работе
 * нет, поэтому конкретный хеш — хеш этого ядра, а не несохранённой программы.
 */
object ProcessingCore {
    fun reference(
        records: List<InputRecord>,
        workFactor: Int,
        isCancelled: () -> Boolean = { false },
    ): FinalResult {
        return finalize(prepare(records, workFactor, isCancelled))
    }

    fun prepare(
        records: List<InputRecord>,
        workFactor: Int,
        isCancelled: () -> Boolean = { false },
    ): List<ProcessedRecord> {
        val prepared = ArrayList<ProcessedRecord>(records.size)
        for (record in records) {
            if (isCancelled()) return prepared
            val transformed = transform(record, workFactor, isCancelled)
            if (isCancelled()) return prepared
            transformed?.let(prepared::add)
        }
        return prepared
    }

    fun finalize(parts: List<ProcessedRecord>): FinalResult {
        val grouped = parts.groupBy { it.groupKey }
        val ordered = grouped.keys.sorted().flatMap { key ->
            grouped.getValue(key).sortedWith(compareBy({ it.score }, { it.id }))
        }
        val sum = ordered.sumOf { it.score }
        val canonical = buildString(ordered.size * 24) {
            for (item in ordered) {
                append(item.id)
                append('|')
                append(item.score)
                append('|')
                append(item.normalized)
                append('\n')
            }
        }
        return FinalResult(
            count = ordered.size,
            sum = sum,
            sha256 = sha256(canonical),
        )
    }

    private fun transform(
        record: InputRecord,
        workFactor: Int,
        isCancelled: () -> Boolean,
    ): ProcessedRecord? {
        if (record.rawText.isEmpty() || record.value < 0) return null
        if (record.id % 8 == 0) return null
        if (isCancelled()) return null
        val normalized = Normalizer.normalize(record.rawText, Normalizer.Form.NFKC)
        val score = integerTransform(record.id, record.value, normalized.length, workFactor, isCancelled)
            ?: return null
        val groupKey = normalized.firstOrNull()?.toString() ?: "#"
        return ProcessedRecord(record.id, normalized, score, groupKey)
    }

    private fun integerTransform(
        id: Int,
        value: Int,
        textLength: Int,
        workFactor: Int,
        isCancelled: () -> Boolean,
    ): Long? {
        var state = value.toLong() xor (id.toLong() * GOLDEN) xor textLength.toLong()
        var accumulator = 0L
        var step = 0
        while (step < workFactor) {
            // Отмена проверяется каждые 256 шагов: иначе один work factor
            // держит поток десятки миллисекунд без реакции на кнопку.
            if ((step and 0xFF) == 0 && isCancelled()) return null
            state = state xor (state shl 13)
            state = state xor (state ushr 7)
            state = state xor (state shl 17)
            accumulator += state
            step++
        }
        return accumulator xor state
    }

    private fun sha256(text: String): String {
        val digest = MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8))
        return digest.joinToString("") { byte -> "%02x".format(byte) }
    }

    private const val GOLDEN = -0x61C8864680B583EBL
}
