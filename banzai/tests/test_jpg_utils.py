import numpy as np
import pytest
from PIL import Image

from banzai.utils import jpg_utils

pytestmark = pytest.mark.smart_stacking

STACK_SHAPE = (120, 160)
BRIGHT_STAR = (30, 40)
SKY = 100.0
SUB_NOISE = 10.0
# An extended object half a sub's noise above the sky: invisible in one sub, clear in a full stack.
FAINT_OBJECT = (slice(60, 76), slice(20, 36))


def make_subs(n_frames):
    """Noisy subs of flat sky plus a bright star, a fainter star and a faint extended object."""
    rng = np.random.default_rng(1)
    subs = rng.normal(SKY, SUB_NOISE, size=(n_frames, *STACK_SHAPE))
    subs[:, BRIGHT_STAR[0], BRIGHT_STAR[1]] += 20000.0
    subs[:, 80, 100] += 2000.0
    subs[:, FAINT_OBJECT[0], FAINT_OBJECT[1]] += 0.5 * SUB_NOISE
    return subs


def make_stack(n_frames):
    """A pixel sum of n subs, like build_stacked_frame makes."""
    return make_subs(n_frames).sum(axis=0)


def stack_noise(n_frames):
    """Random noise of a pixel sum of n subs."""
    return SUB_NOISE * np.sqrt(n_frames)


def region_level(display_image, region):
    """Median display level of a region given in data coordinates (stretch_for_display flips the image)."""
    return float(np.median(np.flipud(display_image)[region]))


def test_stretch_for_display_returns_uint8_2d():
    display_image = jpg_utils.stretch_for_display(np.arange(12).reshape(3, 4))

    assert display_image.dtype == np.uint8
    assert display_image.shape == (3, 4)


def test_block_average():
    averaged = jpg_utils.block_average(np.arange(7 * 10, dtype=np.float32).reshape(7, 10), max_size=5)

    # Factor 2: the odd trailing row is dropped and each output pixel is the mean of a 2x2 block.
    assert averaged.shape == (3, 5)
    assert averaged[0, 0] == pytest.approx(np.mean([0, 1, 10, 11]))
    assert averaged[2, 4] == pytest.approx(np.mean([48, 49, 58, 59]))
    # A side shorter than the shrink factor is kept rather than averaged away.
    assert jpg_utils.block_average(np.ones((1, 100)), max_size=36).shape == (1, 100)
    # stretch_for_display shrinks its input this way.
    assert jpg_utils.stretch_for_display(np.zeros((40, 60)), max_size=36).shape == (20, 30)


@pytest.mark.parametrize('data', [np.full((5, 7), np.nan), np.full((5, 7), 3.0), np.zeros((5, 7))],
                         ids=['all-nan', 'constant', 'all-zero'])
def test_stretch_for_display_featureless_input_is_black(data):
    display_image = jpg_utils.stretch_for_display(data)

    np.testing.assert_array_equal(display_image, np.zeros((5, 7), dtype=np.uint8))


def test_stretch_for_display_nan_speckle_matches_median_fill():
    data = np.arange(25, dtype=float).reshape(5, 5)
    data[2, 3] = np.nan
    median_filled = data.copy()
    median_filled[2, 3] = np.nanmedian(data)

    display_image = jpg_utils.stretch_for_display(data)
    expected_image = jpg_utils.stretch_for_display(median_filled)

    np.testing.assert_array_equal(display_image, expected_image)


def test_sky_stays_fixed_while_a_faint_object_grows_in():
    subs = make_subs(16)
    previews = [jpg_utils.stretch_for_display(subs[:n].sum(axis=0)) for n in (1, 4, 16)]

    # The sky sits at the target grey level in every preview, so only the light collected changes.
    for preview in previews:
        assert np.median(preview) == pytest.approx(jpg_utils.TARGET_BACKGROUND * 255, abs=1.5)
    object_levels = [region_level(preview, FAINT_OBJECT) for preview in previews]
    assert all(earlier < later for earlier, later in zip(object_levels, object_levels[1:])), object_levels
    # The first preview already shows the bright star.
    assert previews[0][STACK_SHAPE[0] - 1 - BRIGHT_STAR[0], BRIGHT_STAR[1]] > 128
    # Black sits a few noise sigmas below the sky, so little of the sky is clipped to zero.
    assert np.mean(previews[-1] == 0) < 0.01


def test_sky_reference_is_the_darkest_sky_not_the_median():
    stack = make_stack(8)
    # Extended emission over the left 60% of the frame, so the median pixel lands on it rather than on empty sky.
    stack[:, :96] += 3 * stack_noise(8)

    display_image = jpg_utils.stretch_for_display(stack)

    empty_sky = (slice(0, STACK_SHAPE[0]), slice(120, STACK_SHAPE[1]))
    emission = (slice(0, STACK_SHAPE[0]), slice(0, 90))
    assert region_level(display_image, empty_sky) == pytest.approx(jpg_utils.TARGET_BACKGROUND * 255, abs=1.5)
    assert region_level(display_image, emission) > region_level(display_image, empty_sky) + 10


def test_estimate_noise_ignores_stars_and_faint_objects():
    assert jpg_utils.estimate_noise(make_stack(8)) == pytest.approx(stack_noise(8), rel=0.1)


@pytest.mark.parametrize(
    'shape,max_size,expected_size',
    [
        pytest.param((1200, 1200), 300, (300, 300), id='small-square'),
        pytest.param((1200, 1200), 900, (900, 900), id='large-square'),
        pytest.param((600, 1200), 300, (300, 150), id='rectangular'),
    ],
)
def test_save_jpg_sizes(tmp_path, shape, max_size, expected_size):
    display_image = np.arange(np.prod(shape), dtype=np.uint32).reshape(shape).astype(np.uint8)
    path = tmp_path / f'{shape[0]}x{shape[1]}-{max_size}.jpg'

    jpg_utils.save_jpg(display_image, path, max_size)

    with Image.open(path) as image:
        assert image.size == expected_size
        assert image.mode == 'L'
