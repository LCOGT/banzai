import math

import numpy as np
from PIL import Image


# The sky's display level, as a fraction of full scale. It is the same in every preview of a stack, so only the
# light collected changes as subs arrive.
TARGET_BACKGROUND = 0.05
# Black sits this many noise sigmas below the sky, so about 0.3% of pure-noise sky pixels clip to black.
SHADOWS_CLIP = 2.8
# Side of the tiles whose medians give the darkest sky level, in display pixels: large enough that a tile's median is
# nearly free of noise, small enough to fit between objects.
SKY_TILE = 38


def midtones_transfer(midtone, x):
    """PixInsight midtones transfer function: maps 0 to 0, ``midtone`` to 0.5 and 1 to 1."""
    return (midtone - 1) * x / ((2 * midtone - 1) * x - midtone)


def estimate_noise(data):
    """Estimate the random noise per pixel of an image.

    Uses the median absolute deviation of differences between neighbouring pixels, so stars and smooth extended
    light barely affect it. Assumes the noise is independent from pixel to pixel.
    """
    differences = np.diff(np.asarray(data, dtype=np.float64), axis=1).ravel()
    differences = differences[np.isfinite(differences)]
    if differences.size == 0:
        return 0.0
    median_absolute_deviation = np.median(np.abs(differences - np.median(differences)))
    return float(1.4826 * median_absolute_deviation / math.sqrt(2))


def dark_sky_level(data):
    """The darkest smooth sky level: the 2nd percentile of the medians of ``SKY_TILE`` pixel tiles.

    Unlike the image median, this stays on empty sky when nebulosity or a galaxy fills much of the frame. Images
    smaller than one tile fall back to the median.
    """
    rows = data.shape[0] // SKY_TILE * SKY_TILE
    columns = data.shape[1] // SKY_TILE * SKY_TILE
    if rows == 0 or columns == 0:
        return float(np.median(data))
    tiles = data[:rows, :columns].reshape(rows // SKY_TILE, SKY_TILE, columns // SKY_TILE, SKY_TILE)
    tile_medians = np.median(tiles.transpose(0, 2, 1, 3).reshape(-1, SKY_TILE * SKY_TILE), axis=1)
    return float(np.percentile(tile_medians, 2))


def stretch_stack(data):
    """Stretch linear image data to [0, 1] for display.

    The stretch is a midtones curve that puts the darkest sky at ``TARGET_BACKGROUND`` and the brightest pixel at
    white. Black sits a fixed number of sigmas of the image's measured noise below the sky, so the curve depends
    only on the image's signal-to-noise.
    """
    noise = estimate_noise(data)
    sky = dark_sky_level(data)
    black = sky - SHADOWS_CLIP * noise
    span = data.max() - black
    if not (noise > 0 and span > 0):
        return np.zeros_like(data)

    midtone = midtones_transfer(TARGET_BACKGROUND, (sky - black) / span)
    return np.clip(midtones_transfer(midtone, np.clip((data - black) / span, 0.0, 1.0)), 0.0, 1.0)


def block_average(data, max_size):
    """Shrink an image by a whole-number factor so its longest side is at most ``max_size``, averaging each block.

    Rows and columns that do not fill a block are dropped.
    """
    factor = max(1, math.ceil(max(data.shape) / max_size))
    factor = min(factor, min(data.shape))  # keep at least one block along a very short side
    rows = data.shape[0] // factor * factor
    columns = data.shape[1] // factor * factor
    blocks = data[:rows, :columns].reshape(rows // factor, factor, columns // factor, factor)
    return blocks.mean(axis=3, dtype=np.float64).mean(axis=1)


def stretch_for_display(data, max_size=1800):
    """Create a display-ready uint8 image from FITS image data.

    The image is shrunk before the stretch, because stretching a full big-sensor frame costs a full-size float64
    copy and GB-scale memory on every arrival.

    Parameters
    ----------
    data : numpy.ndarray
        Two-dimensional image data.
    max_size : int, optional
        Longest side of the stretched image, in pixels, before any JPEG resizing.
    """
    display_data = block_average(np.asarray(data), max_size)

    finite_mask = np.isfinite(display_data)
    if not finite_mask.all():
        fill_value = np.median(display_data[finite_mask]) if finite_mask.any() else 0.0
        display_data = np.where(finite_mask, display_data, fill_value)

    stretched_data = stretch_stack(display_data)
    display_image = np.clip(stretched_data * 255.0, 0.0, 255.0).astype(np.uint8)
    return np.flipud(display_image)


def save_jpg(display_image, path, max_size, quality=85):
    """Save a display image as a grayscale JPEG, shrinking but never upscaling it.

    Parameters
    ----------
    display_image : numpy.ndarray
        Two-dimensional uint8 image, as ``stretch_for_display`` returns.
    path : str or pathlib.Path
        Output JPEG path.
    max_size : int
        Maximum width or height in pixels; PIL thumbnail only shrinks.
    quality : int, optional
        JPEG quality setting.
    """
    image = Image.fromarray(display_image)
    image.thumbnail((max_size, max_size))
    image.save(path, quality=quality)
