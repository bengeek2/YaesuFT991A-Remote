"""The waterfall must draw a signal at its own frequency: the TX marker and the callsign labels are placed by frequency."""
import numpy as np
import pytest

from radio_remote.audio import ftx
from radio_remote.ftx_engine import WF_COLS, waterfall_columns


@pytest.mark.parametrize("hz", [200, 580, 1000, 1500, 2400, 2900])
def test_a_tone_lands_in_the_column_of_its_frequency(hz):
    t = np.arange(2048) / ftx.DECODE_RATE
    power = np.abs(np.fft.rfft(np.sin(2 * np.pi * hz * t) * np.hanning(2048))) ** 2
    cols = waterfall_columns(power)
    assert len(cols) == WF_COLS
    assert abs((int(np.argmax(cols)) + 0.5) * 3000 / WF_COLS - hz) <= 12.5
