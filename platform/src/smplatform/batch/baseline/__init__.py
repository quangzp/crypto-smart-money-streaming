"""Baseline z-score (T3.3b) — luồng Batching: enriched silver → ``g_baseline`` (median/MAD)."""

from smplatform.batch.baseline.job import compute_baseline, refresh_baseline

__all__ = ["compute_baseline", "refresh_baseline"]
