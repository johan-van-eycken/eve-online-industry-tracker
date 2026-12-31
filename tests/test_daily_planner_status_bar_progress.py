from streamlit_ui.components.daily_planner.status_bar import compute_progress


def test_the_bar_shows_the_step_its_phase_and_the_elapsed_time():
    fraction, title, elapsed = compute_progress(
        {"status": "running", "step": "reading corp assets", "phase": 1, "phases": 9, "elapsed_seconds": 72.4})
    assert title == "Computing plan — reading corp assets (phase 1 of 9)"
    assert elapsed == "01:12"
    assert abs(fraction - 1 / 9) < 1e-9


def test_before_the_first_step_the_bar_is_empty_and_the_time_unknown():
    assert compute_progress({"status": "running"}) == (0.0, "Computing plan — starting", "")


def test_a_phase_step_names_its_phase_once():
    _, title, _ = compute_progress({"step": "assigning characters (phase 6)", "phase": 6, "phases": 9})
    assert title == "Computing plan — assigning characters (phase 6 of 9)"
