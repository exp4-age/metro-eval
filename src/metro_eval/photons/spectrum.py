"""Processing and analysis of fluorescence spectra."""

from __future__ import annotations

from contextlib import contextmanager
from copy import copy
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    from numpy.typing import NDArray

    from ..process.anodes import PositionAnode


@dataclass
class Spectrum:
    data: NDArray[np.float64] = field(repr=False)
    anode: PositionAnode
    bins: int | NDArray[np.float64] = 1024
    range: tuple[float, float] = field(default=(0.0, 1.0), init=False)
    time: int | None = None
    norm: list[tuple[float, float]] | None = None
    _x_min_idx: int | None = field(default=None, init=False, repr=False)
    _x_max_idx: int | None = field(default=None, init=False, repr=False)
    _y_min: float | None = field(default=None, init=False, repr=False)
    _y_max: float | None = field(default=None, init=False, repr=False)
    _cache: tuple | None = field(default=None, init=False, repr=False)

    def __post_init__(self):
        if not isinstance(self.bins, int):
            self.bins = np.asarray(self.bins, dtype=np.float64)

        # remove roi from anode so that it can be handled here
        # to avoid artifacts from the roi not matching the binning
        if self.anode.roi:
            (x_min, x_max), (self._y_min, self._y_max) = self.anode.roi
            self._set_x_roi(x_min, x_max)
            self.anode = replace(self.anode, roi=None)

    def _set_x_roi(self, x_min: float, x_max: float):
        if isinstance(self.bins, int):
            dx = (self.range[1] - self.range[0]) / self.bins
            self._x_min_idx = int(np.ceil((x_min - self.range[0]) / dx))
            self._x_max_idx = int(np.ceil((x_max - self.range[0]) / dx))
        else:
            self._x_min_idx = int(np.searchsorted(self.bins, x_min))
            self._x_max_idx = int(np.searchsorted(self.bins, x_max))

    def with_data(
        self, data: NDArray[np.float64], *norm: tuple[float, float]
    ) -> Spectrum:
        spec = copy(self)
        spec.data = data
        spec.norm = list(norm)
        return spec

    def bin_edges(self):
        if isinstance(self.bins, int):
            return np.linspace(*self.range, self.bins + 1)
        else:
            return self.bins

    @contextmanager
    def rotate(self, angle: float):
        anode = self.anode
        cache = self._cache
        try:
            self.anode = replace(anode, rotation=anode.rotation + angle)
            self._cache = None
            yield None
        finally:
            self.anode = anode
            self._cache = cache

    @contextmanager
    def roi(
        self,
        x: tuple[float, float] | None = None,
        y: tuple[float, float] | None = None,
    ):
        x_min_idx, x_max_idx = self._x_min_idx, self._x_max_idx
        y_min, y_max = self._y_min, self._y_max
        cache = self._cache
        try:
            if x:
                self._set_x_roi(*x)
            if y:
                self._y_min, self._y_max = y
            self._cache = None
            yield None
        finally:
            self._x_min_idx, self._x_max_idx = x_min_idx, x_max_idx
            self._y_min, self._y_max = y_min, y_max
            self._cache = cache

    def __call__(self):
        if self._cache:
            return self._cache

        xy = self.anode.process(self.data)

        # apply y roi filter
        if self._y_min:
            xy = xy[xy[:, 1] > self._y_min]
        if self._y_max:
            xy = xy[xy[:, 1] < self._y_max]

        # histogram the data
        hist = np.histogram(xy[:, 0], bins=self.bins, range=self.range)[0]
        hist = np.asarray(hist, dtype=np.float64)

        # apply x roi filter
        if self._x_min_idx:
            hist[: self._x_min_idx] = 0
        if self._x_max_idx:
            hist[self._x_max_idx :] = 0

        if self.norm:
            norm_value, rel_variance = 1.0, 0.0
            for val, err in self.norm:
                norm_value *= val
                rel_variance += (err / val) ** 2

            spec_rel_variance = np.zeros_like(hist)
            np.divide(1.0, hist, out=spec_rel_variance, where=hist > 0)
            hist = hist / norm_value
            err = hist * np.sqrt(spec_rel_variance + rel_variance)
        else:
            err = np.sqrt(hist)

        if self.time:
            hist = hist / self.time
            err = err / self.time

        self._cache = hist, err

        return hist, err

    def pos(self):
        xy = self.anode.process(self.data)

        # apply y roi filter
        if self._y_min:
            xy = xy[xy[:, 1] > self._y_min]
        if self._y_max:
            xy = xy[xy[:, 1] < self._y_max]

        # apply x roi filter
        xe = self.bin_edges()
        if self._x_min_idx:
            x_min = xe[self._x_min_idx]
            xy = xy[xy[:, 0] > x_min]
        if self._x_max_idx:
            x_max = xe[self._x_max_idx]
            xy = xy[xy[:, 0] < x_max]

        return xy
