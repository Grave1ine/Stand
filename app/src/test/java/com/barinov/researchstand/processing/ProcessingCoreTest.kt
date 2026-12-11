package com.barinov.researchstand.processing

import com.barinov.researchstand.model.ExperimentConfig
import com.barinov.researchstand.model.LoadLevel
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.atomic.AtomicBoolean

class ProcessingCoreTest {
    @Test
    fun outputCountsMatchCalibrationSizes() {
        LoadLevel.entries.forEach { load ->
            val records = DatasetGenerator.generate(load.inputCount, ExperimentConfig.SEED)
            val result = ProcessingCore.reference(records, workFactor = 1)
            assertEquals(load.expectedOutput, result.count)
        }
    }

    @Test
    fun chunkMergeMatchesSinglePass() {
        val records = DatasetGenerator.generate(LoadLevel.SMALL.inputCount, ExperimentConfig.SEED)
        val whole = ProcessingCore.reference(records, workFactor = 1)
        val merged = ProcessingCore.finalize(
            DatasetGenerator.split(records).flatMap { chunk ->
                ProcessingCore.prepare(chunk.records, workFactor = 1)
            },
        )
        assertEquals(whole.count, merged.count)
        assertEquals(whole.sum, merged.sum)
        assertEquals(whole.sha256, merged.sha256)
    }

    @Test
    fun sameSeedGivesSameHash() {
        val first = ProcessingCore.reference(
            DatasetGenerator.generate(128, ExperimentConfig.SEED),
            workFactor = 3,
        )
        val second = ProcessingCore.reference(
            DatasetGenerator.generate(128, ExperimentConfig.SEED),
            workFactor = 3,
        )
        assertEquals(first.sha256, second.sha256)
    }

    @Test
    fun workFactorChangesScore() {
        val records = DatasetGenerator.generate(32, ExperimentConfig.SEED)
        val light = ProcessingCore.reference(records, workFactor = 1)
        val heavy = ProcessingCore.reference(records, workFactor = 2)
        assertEquals(light.count, heavy.count)
        assertNotEquals(light.sum, heavy.sum)
    }

    @Test
    fun prepareStopsWhenCancelled() {
        val records = DatasetGenerator.generate(LoadLevel.SMALL.inputCount, ExperimentConfig.SEED)
        val cancelled = AtomicBoolean(false)
        var seen = 0
        val prepared = ProcessingCore.prepare(records, workFactor = LoadLevel.SMALL.workFactor) {
            seen += 1
            if (seen > 4) cancelled.set(true)
            cancelled.get()
        }
        assertTrue(prepared.size < LoadLevel.SMALL.expectedOutput)
    }
}
