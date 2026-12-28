"""The 4 MiB chunk floor (wcrp FILE004d) of the dask-aligned netCDF encoding."""

from math import prod

from pycmor.std_lib.files import CHUNK_FLOOR_BYTES, _grow_to_chunk_floor


def test_last_dim_grows_first_and_earlier_dims_are_kept():
    # FESOM unstructured, (12, 18724) float32 = 0.9 MB: only ncells grows.
    assert _grow_to_chunk_floor((12, 18724), (12, 3140000), 4) == (12, 87382)


def test_a_whole_last_dim_hands_on_to_the_next():
    # HR 1pctCO2 absscint g131 1968-1999: lat split into blocks of 26.
    chunks = _grow_to_chunk_floor((12, 1, 26, 720), (12, 1, 180, 720), 4)
    assert chunks[0] == 12 and chunks[1] == 1 and chunks[3] == 720
    assert prod(chunks) * 4 >= CHUNK_FLOOR_BYTES and chunks[2] <= 180


def test_a_variable_below_the_floor_becomes_one_chunk():
    assert _grow_to_chunk_floor((1, 10, 10), (12, 90, 180), 4) == (12, 90, 180)


def test_chunks_at_the_floor_are_untouched():
    assert _grow_to_chunk_floor((12, 1, 180, 720), (12, 1, 180, 720), 4) == (12, 1, 180, 720)
    assert _grow_to_chunk_floor((1, 1024, 1024), (12, 1024, 1024), 4) == (1, 1024, 1024)
