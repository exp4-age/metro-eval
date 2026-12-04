"""Anodes for position-sensitive detectors."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    from numpy.typing import ArrayLike, NDArray

__all__ = [
    "anodes",
    "PocoAnode",
    "WsaAnode",
    "DldAnodeXY",
    "DldAnodeUVW",
    "DldAnodeUV",
    "DldAnodeUW",
    "DldAnodeVW",
]


type QuadT = tuple[int, int, int, int]
type HexT = tuple[int, int, int, int, int, int]


@dataclass(frozen=True)
class PositionAnode:
    """Generic anode as a parent class for all anodes.

    Parameters
    ----------
    rotation: int or float
        Rotation of detector.
    scale: [float, float]
        scale = (scale_x, scale_y)
    offset: [float, float]
        offset = (offset_x, offset_y)
    roi: [[float, float], [float, float]]
        roi = ((x_min, x_max), (y_min, y_max))

    """

    rotation: int | float
    scale: tuple[float, float]
    offset: tuple[float, float]
    channels: tuple[int, ...] = field(default=(0, 1), repr=False)
    roi: tuple[tuple[float, float], tuple[float, float]] | None = None
    transform_matrix: NDArray[np.float64] = field(init=False, repr=False)
    offset_vector: NDArray[np.float64] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        t = np.deg2rad(self.rotation, dtype=np.float64)
        st, ct = np.sin(t), np.cos(t)

        # Prepare rotation and scaling matrix
        transform = np.array(
            (
                (ct * self.scale[0], -st * self.scale[1]),
                (st * self.scale[0], ct * self.scale[1]),
            ),
            dtype=np.float64,
        )

        # Prepare the offset vector
        offset = np.array(self.offset, dtype=np.float64) + 0.5

        # Set as attributes
        object.__setattr__(self, "transform_matrix", transform)
        object.__setattr__(self, "offset_vector", offset)

    def process(self, data: ArrayLike) -> NDArray[np.float64]:
        """Process, rotate, scale and shift the delay-line data.

        If a region of interest is set for the anode, it is applied
        after the processing.

        The rotation, scaling and shifting is the same for all
        anodes. The conversion from delay-line timings to x and y
        positions is handled by each anode type's `to_pos`.

        Parameters
        ----------
        data: array_like
            2d array containing the delay-line data.

        """
        data = np.asarray(data, dtype=np.float64)

        assert data.ndim == 2
        assert max(self.channels) < data.shape[1]

        xy = self.to_pos(data)

        xy = xy - 0.5
        xy = xy.dot(self.transform_matrix) + self.offset_vector

        if self.roi is not None:
            x, y = xy[:, 0], xy[:, 1]
            (xmin, xmax), (ymin, ymax) = self.roi
            mask = (x > xmin) & (x < xmax) & (y > ymin) & (y < ymax)
            return xy[mask]
        else:
            return xy

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        return data[:, self.channels]


@dataclass(frozen=True)
class WsaAnode(PositionAnode):
    scale: tuple[float, float] = (3, 3)
    offset: tuple[float, float] = (0.8, 0.8)
    scale_a: float = 0.8
    scale_b: float = 0.65
    scale_c: float = 1.5
    offset_a: float = 0
    offset_b: float = 0
    offset_c: float = 0
    channels: tuple[int, int, int] = field(default=(0, 1, 2), repr=False)

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        a = self.scale_a * data[:, self.channels[0]] + self.offset_a
        b = self.scale_b * data[:, self.channels[1]] + self.offset_b
        abc = a + b + self.scale_c * data[:, self.channels[2]] + self.offset_c

        pos = np.empty((a.shape[0], 2), dtype=np.float64)
        pos[:, 0] = a / abc
        pos[:, 1] = b / abc

        return pos


@dataclass(frozen=True)
class PocoAnode(PositionAnode):
    scale: tuple[float, float] = (5e-4, 5e-4)
    offset: tuple[float, float] = (0, 0)


@dataclass(frozen=True)
class DldAnode(PositionAnode):
    scale: tuple[float, float] = (1e-5, 1e-5)
    offset: tuple[float, float] = (0, 0)


@dataclass(frozen=True)
class DldAnodeXY(DldAnode):
    """DLD anode for the xy mode in metro and a Roentdek OpenFace
    quad delay-line detector.

    """

    scale: tuple[float, float] = (5e-6, 5e-6)
    channels: QuadT = field(default=(0, 1, 2, 3), repr=False)

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        n_rows, n_cols = data.shape
        assert max(self.channels) < n_cols

        pos = np.empty((n_rows, 2), dtype=np.float64)
        pos[:, 0] = data[:, self.channels[0]] - data[:, self.channels[1]]
        pos[:, 1] = data[:, self.channels[2]] - data[:, self.channels[3]]

        # TODO: optimize calibration, the factor 1.06 is just by eye for now;
        # also, a cross correction should be done (software or hardware)
        np.multiply(pos[:, 1], 1.06, out=pos[:, 1])

        return pos


@dataclass(frozen=True)
class DldAnodeUVW(DldAnode):
    """Anode used with the uvw mode in metro and a Roentdek Hex
    delay-line detector.

    """

    channels: HexT = field(default=(0, 1, 2, 3, 4, 5), repr=False)

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        n_rows, n_cols = data.shape
        assert max(self.channels) < n_cols

        u = data[:, self.channels[0]] - data[:, self.channels[1]]
        v = data[:, self.channels[2]] - data[:, self.channels[3]]
        w = data[:, self.channels[4]] - data[:, self.channels[5]]

        pos = np.empty((n_rows, 2), dtype=np.float64)
        pos[:, 0] = (2 * u - v - w) / 3
        pos[:, 1] = (v - w) / np.sqrt(3)

        return pos


@dataclass(frozen=True)
class DldAnodeUV(DldAnode):
    channels: QuadT = field(default=(0, 1, 2, 3), repr=False)

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        n_rows, n_cols = data.shape
        assert max(self.channels) < n_cols

        u = data[:, self.channels[0]] - data[:, self.channels[1]]
        v = data[:, self.channels[2]] - data[:, self.channels[3]]

        pos = np.empty((n_rows, 2), dtype=np.float64)
        pos[:, 0] = u
        pos[:, 1] = (u + 2 * v) / np.sqrt(3)

        return pos


@dataclass(frozen=True)
class DldAnodeUW(DldAnode):
    channels: QuadT = field(default=(0, 1, 4, 5), repr=False)

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        n_rows, n_cols = data.shape
        assert max(self.channels) < n_cols

        u = data[:, self.channels[0]] - data[:, self.channels[1]]
        w = data[:, self.channels[2]] - data[:, self.channels[3]]

        pos = np.empty((n_rows, 2), dtype=np.float64)
        pos[:, 0] = u
        pos[:, 1] = -(u + 2 * w) / np.sqrt(3)

        return pos


@dataclass(frozen=True)
class DldAnodeVW(DldAnode):
    channels: QuadT = field(default=(2, 3, 4, 5), repr=False)

    def to_pos(self, data: NDArray[np.float64]) -> NDArray[np.float64]:
        n_rows, n_cols = data.shape
        assert max(self.channels) < n_cols

        v = data[:, self.channels[0]] - data[:, self.channels[1]]
        w = data[:, self.channels[2]] - data[:, self.channels[3]]

        pos = np.empty((n_rows, 2), dtype=np.float64)
        pos[:, 0] = -v - w
        pos[:, 1] = (v - w) / np.sqrt(3)

        return pos


anodes = {
    "poco": PocoAnode,
    "wsa": WsaAnode,
    "dld_xy": DldAnodeXY,
    "dld_uvw": DldAnodeUVW,
    "dld_uv": DldAnodeUV,
    "dld_uw": DldAnodeUW,
    "dld_vw": DldAnodeVW,
}
