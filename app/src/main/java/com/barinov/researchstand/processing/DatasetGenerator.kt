package com.barinov.researchstand.processing

import com.barinov.researchstand.model.ExperimentConfig
import java.util.Random

data class InputRecord(
    val id: Int,
    val rawText: String,
    val value: Int,
)

data class Chunk(
    val index: Int,
    val records: List<InputRecord>,
)

/**
 * Набор строится до измеряемого интервала. Зерно фиксировано, поэтому
 * все стратегии получают одни и те же записи.
 */
object DatasetGenerator {
    fun generate(count: Int, seed: Long = ExperimentConfig.SEED): List<InputRecord> {
        val random = Random(seed)
        return List(count) { index ->
            val value = random.nextInt(10_000)
            InputRecord(
                id = index,
                rawText = "rec-$index-\uFB01-$value",
                value = value,
            )
        }
    }

    fun split(records: List<InputRecord>, parts: Int = ExperimentConfig.CHUNK_COUNT): List<Chunk> {
        require(parts > 0)
        val base = records.size / parts
        val extra = records.size % parts
        var start = 0
        return List(parts) { index ->
            val length = base + if (index < extra) 1 else 0
            val slice = records.subList(start, start + length).toList()
            start += length
            Chunk(index, slice)
        }
    }
}
