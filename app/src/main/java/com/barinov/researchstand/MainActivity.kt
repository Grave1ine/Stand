package com.barinov.researchstand

import android.os.Bundle
import android.util.TypedValue
import android.widget.AdapterView
import android.widget.ArrayAdapter
import android.widget.Toast
import androidx.activity.viewModels
import androidx.appcompat.app.AppCompatActivity
import androidx.core.view.ViewCompat
import androidx.core.view.WindowCompat
import androidx.core.view.WindowInsetsCompat
import androidx.core.view.updatePadding
import com.barinov.researchstand.databinding.ActivityMainBinding
import com.barinov.researchstand.model.LoadLevel
import com.barinov.researchstand.model.Scenario
import com.barinov.researchstand.model.StrategyId
import java.io.File

class MainActivity : AppCompatActivity() {
    private val viewModel: ResearchViewModel by viewModels()
    private lateinit var binding: ActivityMainBinding

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        binding = ActivityMainBinding.inflate(layoutInflater)
        WindowCompat.setDecorFitsSystemWindows(window, false)
        setContentView(binding.root)
        setSupportActionBar(binding.toolbar)
        applyWindowInsets()
        viewModel.attachMarker(binding.probeMarker)

        bindSpinner(binding.strategySpinner, StrategyId.entries.map { it.title })
        bindSpinner(binding.scenarioSpinner, Scenario.entries.map { it.title })
        bindSpinner(binding.loadSpinner, LoadLevel.entries.map { it.title })
        binding.strategySpinner.setSelection(StrategyId.COROUTINES.ordinal)
        showHint()
        binding.strategySpinner.onItemSelectedListener = object : AdapterView.OnItemSelectedListener {
            override fun onItemSelected(parent: AdapterView<*>?, view: android.view.View?, position: Int, id: Long) {
                showHint()
            }

            override fun onNothingSelected(parent: AdapterView<*>?) = Unit
        }

        binding.startButton.setOnClickListener {
            viewModel.attachMarker(binding.probeMarker)
            viewModel.start(
                StrategyId.entries[binding.strategySpinner.selectedItemPosition],
                Scenario.entries[binding.scenarioSpinner.selectedItemPosition],
                LoadLevel.entries[binding.loadSpinner.selectedItemPosition],
            )
        }
        binding.cancelButton.setOnClickListener { viewModel.cancel() }
        binding.exportButton.setOnClickListener { export() }

        viewModel.state.observe(this) { state ->
            binding.statusText.text = state.phase
            binding.reportText.text = state.report
            binding.startButton.isEnabled = !state.running
            binding.strategySpinner.isEnabled = !state.running
            binding.scenarioSpinner.isEnabled = !state.running
            binding.loadSpinner.isEnabled = !state.running
        }
    }

    private fun showHint() {
        val strategy = StrategyId.entries[binding.strategySpinner.selectedItemPosition]
        binding.hintText.text = if (strategy == StrategyId.MAIN_BLOCKING) {
            "Контроль считает на главном потоке. Пока идёт расчёт, интерфейс и кнопка «Отмена» не отвечают."
        } else {
            "Flow здесь не отдельный движок: это конвейер частей на корутинах. Корутины без Flow считают те же части через async/awaitAll."
        }
    }

    private fun export() {
        val json = viewModel.state.value?.exportJson
        if (json == null) {
            Toast.makeText(this, "Сначала дождитесь завершённого запуска", Toast.LENGTH_SHORT).show()
            return
        }
        val file = File(filesDir, "last-run.json")
        file.writeText(json)
        Toast.makeText(this, "Сохранено: ${file.absolutePath}", Toast.LENGTH_LONG).show()
    }

    private fun bindSpinner(spinner: android.widget.Spinner, titles: List<String>) {
        spinner.adapter = ArrayAdapter(this, android.R.layout.simple_spinner_dropdown_item, titles)
    }

    private fun applyWindowInsets() {
        val actionBarSize = TypedValue().let { value ->
            theme.resolveAttribute(androidx.appcompat.R.attr.actionBarSize, value, true)
            TypedValue.complexToDimensionPixelSize(value.data, resources.displayMetrics)
        }
        val scroll = binding.contentScroll
        val initialScrollLeft = scroll.paddingLeft
        val initialScrollTop = scroll.paddingTop
        val initialScrollRight = scroll.paddingRight
        ViewCompat.setOnApplyWindowInsetsListener(binding.toolbar) { view, insets ->
            val bars = insets.getInsets(
                WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout(),
            )
            view.updatePadding(top = bars.top)
            view.minimumHeight = actionBarSize + bars.top
            scroll.updatePadding(
                left = initialScrollLeft + bars.left,
                top = initialScrollTop,
                right = initialScrollRight + bars.right,
                bottom = bars.bottom,
            )
            insets
        }
        ViewCompat.requestApplyInsets(binding.toolbar)
    }
}
