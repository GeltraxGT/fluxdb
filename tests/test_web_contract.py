"""Contract tests for the FluxDB visualiser (Slice B).

Static checks only: the page must be vanilla, self-contained, honest about
being a simulation, keyboard/reduced-motion friendly, and wired to load
benchmark results from ../benchmark/results.json with a labelled fallback.
"""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "web"
HTML_PATH = WEB / "index.html"
CSS_PATH = WEB / "flux.css"
JS_PATH = WEB / "flux.js"


def read(path):
    return path.read_text(encoding="utf-8")


class TestWebFilesExist(unittest.TestCase):
    def test_files_exist_and_nonempty(self):
        for path in (HTML_PATH, CSS_PATH, JS_PATH):
            self.assertTrue(path.is_file(), f"missing {path}")
            self.assertGreater(path.stat().st_size, 500, f"suspiciously small {path}")

    def test_html_links_local_assets_only(self):
        html = read(HTML_PATH)
        self.assertIn('href="flux.css"', html)
        self.assertIn('src="flux.js"', html)


class TestNoExternalResources(unittest.TestCase):
    def test_no_external_urls_anywhere(self):
        for path in (HTML_PATH, CSS_PATH, JS_PATH):
            text = read(path)
            self.assertNotRegex(text, r"https?://", f"external URL in {path.name}")
            self.assertNotRegex(text, r"""(?:src|href)\s*=\s*["']//""",
                                f"protocol-relative resource in {path.name}")

    def test_no_css_imports_or_remote_fonts(self):
        css = read(CSS_PATH)
        self.assertNotIn("@import", css)
        self.assertNotRegex(css, r"url\(\s*['\"]?https?:", "remote CSS url()")

    def test_no_external_js_imports(self):
        js = read(JS_PATH)
        self.assertNotRegex(js, r"\bimport\s*\(|\brequire\s*\(", "JS must be vanilla, no imports")


class TestHonestLabelling(unittest.TestCase):
    def test_honest_label_present(self):
        html = read(HTML_PATH)
        self.assertIn(
            "Simulation of the engine's policy — the real engine is the Python package",
            html,
        )

    def test_benchmark_placeholder_labelled(self):
        html = read(HTML_PATH)
        self.assertIn("benchmark-placeholder", html)
        self.assertIn("Benchmark results land with integration", html)


class TestControlsAndStates(unittest.TestCase):
    REQUIRED_IDS = [
        "loading-state", "btn-play", "btn-step", "speed-select", "preset-select",
        "btn-reset", "key-input", "btn-put", "btn-get", "btn-delete",
        "btn-flush", "btn-compact", "force-compact", "status-line",
        "stat-segments", "stat-records", "stat-space-amp", "stat-bloom-skips",
        "segments-lane", "active-log", "memtable-count", "empty-state",
        "probe-panel", "policy-panel", "event-log",
        "benchmark-body", "benchmark-placeholder",
    ]

    def test_required_ids_present(self):
        html = read(HTML_PATH)
        for element_id in self.REQUIRED_IDS:
            self.assertIn(f'id="{element_id}"', html, f"missing id {element_id}")

    def test_workload_presets_present(self):
        html = read(HTML_PATH)
        for preset in ("uniform", "hot-key", "cold-archive"):
            self.assertIn(f'value="{preset}"', html)

    def test_loading_state_present_and_removed_by_js(self):
        self.assertIn("loading-state", read(HTML_PATH))
        self.assertIn("loading-state", read(JS_PATH))

    def test_empty_and_error_states_present(self):
        html = read(HTML_PATH)
        self.assertIn("No sealed segments yet", html)
        self.assertIn("No read yet", html)
        js = read(JS_PATH)
        self.assertIn("Invalid key", js)
        self.assertIn("failed to start", js)

    def test_keyboard_accessibility_hooks(self):
        html = read(HTML_PATH)
        self.assertIn('aria-pressed="false"', html)          # play/pause toggle
        self.assertIn('aria-live="polite"', html)            # status announcements
        self.assertIn("<kbd>P</kbd>", html)                  # documented shortcuts
        js = read(JS_PATH)
        self.assertIn('addEventListener("keydown"', js)
        self.assertIn(":focus-visible", read(CSS_PATH))

    def test_status_never_colour_only(self):
        js = read(JS_PATH)
        for label in ("HOT", "WARM", "COOL", "COLD"):
            self.assertIn(f'"{label}"', js)
        self.assertIn("BLOOM SKIP", js)
        self.assertIn("temp.toFixed(2)", js)  # numeric temperature shown


class TestReducedMotion(unittest.TestCase):
    def test_css_media_query(self):
        self.assertIn("@media (prefers-reduced-motion: reduce)", read(CSS_PATH))

    def test_js_checks_reduced_motion(self):
        js = read(JS_PATH)
        self.assertIn('matchMedia("(prefers-reduced-motion: reduce)")', js)
        self.assertIn("REDUCED_MOTION", js)


class TestSimulationPolicy(unittest.TestCase):
    def test_temperature_and_score_formulae(self):
        js = read(JS_PATH)
        self.assertIn("Math.exp(-age / TAU_SECONDS) + Math.min(seg.heat, 1.0)", js)
        self.assertIn("overlap * meanTemp", js)
        self.assertIn("MERGE_THRESHOLD = 0.25", js)

    def test_bloom_and_learned_index_modelled(self):
        js = read(JS_PATH)
        self.assertIn("bloomMaybe", js)
        self.assertIn("learnedPredict", js)
        self.assertIn("bounded scan", js)

    def test_deterministic_query_params_documented(self):
        html = read(HTML_PATH)
        self.assertIn("preset=hot-key", html)
        self.assertIn("prerun", html)
        js = read(JS_PATH)
        self.assertIn("URLSearchParams", js)
        for param in ("preset", "autoplay", "seed", "prerun", "speed", "probe"):
            self.assertIn(f'params.get("{param}")', js)


class TestBenchmarkWiring(unittest.TestCase):
    def test_fetch_path_present(self):
        js = read(JS_PATH)
        self.assertIn('fetch("../benchmark/results.json"', js)

    def test_defensive_schema_handling(self):
        js = read(JS_PATH)
        self.assertIn("Array.isArray(data.workloads)", js)
        self.assertIn("fluxdb_ops_s", js)
        self.assertIn("sqlite_ops_s", js)
        self.assertIn("generated_ms", js)
        # fetch failure keeps the labelled placeholder
        self.assertIn(".catch(", js)


if __name__ == "__main__":
    unittest.main()
