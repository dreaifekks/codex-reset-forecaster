#!/usr/bin/env python3
"""
Compute-Agnostic Offline Trainer for codex-reset-forecaster.

Reads ONLY a self-contained training-bundle/1 directory and writes a
schema-compliant model-bundle/1 directory consumable by forecaster-collector
and forecaster-web without restarting either service.

Auto-detects available compute backends in priority order:
  1. PyTorch (CUDA GPU -> MPS -> CPU)
  2. JAX (TPU -> GPU -> CPU)
  3. NumPy (vectorized CPU)
  4. Python standard library fallback (zero dependencies)

Supports architectures:
  - linear -> portable-model/1 (ridge_logistic_hazard/1)
  - mlp    -> portable-model/1 (mlp_tabular_hazard/1, optional deep ensemble)
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import io
import json
import math
import os
from pathlib import Path
import random
import shutil
import sys
import tarfile
import tempfile
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

EPSILON = 1e-12
PORTABLE_MODEL_SCHEMA = "portable-model/1"
MODEL_BUNDLE_SCHEMA = "model-bundle/1"
EVALUATION_SUMMARY_SCHEMA = "offline-evaluation-summary/1"
CALIBRATION_PROFILES_SCHEMA = "calibration-profiles/1"
NOTIFICATION_CALIBRATION_SCHEMA = "notification-threshold-calibration/1"
PROBABILITY_PROFILE_SCHEMA = "probability-threshold-profile/1"
RIDGE_ARCH = "ridge_logistic_hazard/1"
MLP_ARCH = "mlp_tabular_hazard/1"
MODEL_ARTIFACT_VERSION = "reset-model-artifact/0.3.2"
MODEL_VERSION_PREFIX = "reset-model/0.3.2"
PROBABILITY_PROFILE_POINT_MINIMUM_WINDOWS = 20


# ---------------------------------------------------------------------------
# ECMAScript / Node.js stableStringify & SHA-256 parity
# ---------------------------------------------------------------------------

def js_number_repr(value: float) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        if -10**21 < value < 10**21:
            return str(value)
        value = float(value)
    if not math.isfinite(value):
        return "null"
    if value == 0.0:
        return "0"
    neg = value < 0.0
    av = -value if neg else value
    # Extract shortest round-trip significant digits from Python repr (Ryu/David Gay)
    raw = repr(av)
    if "e" in raw or "E" in raw:
        mant, exp_str = raw.lower().split("e")
        exp = int(exp_str)
    else:
        mant = raw
        exp = 0
    if "." in mant:
        int_part, frac_part = mant.split(".")
        digits = int_part + frac_part
        n = len(int_part) + exp
    else:
        digits = mant
        n = len(mant) + exp
    # Strip leading zeros (adjusting n) and trailing zeros
    stripped_leading = digits.lstrip("0")
    n -= len(digits) - len(stripped_leading)
    s = stripped_leading.rstrip("0")
    if not s:
        return "0"
    k = len(s)
    if k <= n <= 21:
        out = s + "0" * (n - k)
    elif 0 < n <= 21:
        out = s[:n] + "." + s[n:]
    elif -6 < n <= 0:
        out = "0." + "0" * (-n) + s
    else:
        mantissa = s[0] if k == 1 else f"{s[0]}.{s[1:]}"
        e_val = n - 1
        e_sign = "+" if e_val >= 0 else "-"
        out = f"{mantissa}e{e_sign}{abs(e_val)}"
    return f"-{out}" if neg else out


def js_stable_stringify(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return js_number_repr(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(js_stable_stringify(item) for item in value) + "]"
    if isinstance(value, dict):
        keys = sorted(value.keys())
        parts = [f"{json.dumps(k, ensure_ascii=False)}:{js_stable_stringify(value[k])}" for k in keys]
        return "{" + ",".join(parts) + "}"
    raise TypeError(f"Unsupported type for stableStringify: {type(value)}")


def sha256_hex(value: Any) -> str:
    text = value if isinstance(value, str) else js_stable_stringify(value)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def hash_label(value: Any) -> str:
    return f"sha256:{sha256_hex(value)}"


def clamp(v: float, lo: float, hi: float) -> float:
    return lo if v < lo else (hi if v > hi else v)


def sigmoid_scalar(x: float) -> float:
    if x >= 0.0:
        return 1.0 / (1.0 + math.exp(-x))
    ex = math.exp(x)
    return ex / (1.0 + ex)


def softplus_scalar(x: float) -> float:
    if x > 30.0:
        return x
    if x < -30.0:
        return math.exp(x)
    return math.log1p(math.exp(x))


def parse_iso(ts: str) -> datetime:
    if ts.endswith("Z"):
        ts = ts[:-1] + "+00:00"
    return datetime.fromisoformat(ts).astimezone(timezone.utc)


def format_iso(dt: datetime) -> str:
    dt_utc = dt.astimezone(timezone.utc)
    ms = dt_utc.microsecond // 1000
    return dt_utc.strftime("%Y-%m-%dT%H:%M:%S") + f".{ms:03d}Z"


def write_json_atomic(file_path: Path, payload: Any) -> None:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = file_path.with_suffix(file_path.suffix + f".tmp.{os.getpid()}")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)
        fh.write("\n")
    tmp.replace(file_path)


# ---------------------------------------------------------------------------
# Backend auto-detection
# ---------------------------------------------------------------------------

def detect_backend(requested: str) -> tuple[str, Any]:
    req = requested.lower()
    if req in ("auto", "torch", "pytorch"):
        try:
            import torch  # type: ignore

            if torch.cuda.is_available():
                return ("pytorch-cuda", torch)
            if hasattr(torch.backends, "mps") and torch.backends.mps.is_available():
                return ("pytorch-mps", torch)
            if req in ("torch", "pytorch"):
                return ("pytorch-cpu", torch)
            # If CPU-only torch is installed, prefer it for MLP or allow numpy for linear
            return ("pytorch-cpu", torch)
        except ImportError:
            if req in ("torch", "pytorch"):
                raise RuntimeError("PyTorch requested (--backend torch) but torch is not installed")
    if req in ("auto", "jax"):
        try:
            import jax  # type: ignore

            backend = jax.default_backend()
            label = f"jax-{backend}"
            return (label, jax)
        except ImportError:
            if req == "jax":
                raise RuntimeError("JAX requested (--backend jax) but jax is not installed")
    if req in ("auto", "numpy"):
        try:
            import numpy as np  # type: ignore

            return ("python-numpy-cpu", np)
        except ImportError:
            if req == "numpy":
                raise RuntimeError("NumPy requested (--backend numpy) but numpy is not installed")
    if req in ("auto", "stdlib"):
        return ("python-stdlib-cpu", None)
    raise ValueError(f"Unknown backend: {requested}")


# ---------------------------------------------------------------------------
# Feature support gate & Winsorized standardization (exact JS parity)
# ---------------------------------------------------------------------------

def assess_feature_support(
    neg_rows: list[list[float]],
    event_intervals: list[tuple[list[list[float]], list[float]]],
    feature_names: list[str],
    policy: dict[str, Any],
) -> dict[str, Any]:
    enabled = bool(policy.get("enabled", False))
    min_pos = int(policy.get("minimum_nonzero_positive_events", 3))
    min_neg = int(policy.get("minimum_nonzero_negative_hours", 24))
    max_corr = float(policy.get("maximum_absolute_pairwise_correlation", 0.995))
    eps = float(policy.get("nonzero_epsilon", 1e-12))

    exposed: list[tuple[list[float], float]] = []
    for row in neg_rows:
        exposed.append((row, 1.0))
    for rows, exposures in event_intervals:
        for row, ex in zip(rows, exposures):
            w = clamp(float(ex), 0.0, 1.0)
            if w > 0.0:
                exposed.append((row, w))

    total_w = sum(w for _, w in exposed)
    features = []
    for j, name in enumerate(feature_names):
        pos_ev_cnt = 0
        pos_row_cnt = 0
        for rows, exposures in event_intervals:
            found = False
            for row, ex in zip(rows, exposures):
                if clamp(float(ex), 0.0, 1.0) > 0.0 and abs(row[j]) > eps:
                    pos_row_cnt += 1
                    found = True
            if found:
                pos_ev_cnt += 1
        neg_cnt = sum(1 for row in neg_rows if abs(row[j]) > eps)
        wmean = 0.0 if total_w == 0.0 else sum(w * row[j] for row, w in exposed) / total_w
        wvar = 0.0 if total_w == 0.0 else sum(w * (row[j] - wmean) ** 2 for row, w in exposed) / total_w
        reasons = []
        if enabled:
            if pos_ev_cnt < min_pos:
                reasons.append("insufficient_positive_support")
            if neg_cnt < min_neg:
                reasons.append("insufficient_negative_support")
            if wvar <= eps * eps:
                reasons.append("zero_variance")
        features.append({
            "feature_name": name,
            "feature_index": j,
            "status": reasons[0] if reasons else "active",
            "reasons": reasons,
            "positive_nonzero_event_count": pos_ev_cnt,
            "positive_nonzero_row_count": pos_row_cnt,
            "negative_nonzero_hour_count": neg_cnt,
            "total_nonzero_row_count": pos_row_cnt + neg_cnt,
            "weighted_mean": wmean,
            "weighted_variance": wvar,
            "collinear_with": None,
        })

    eligible = [f for f in features if f["status"] == "active"]
    parent = {f["feature_index"]: f["feature_index"] for f in eligible}

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    corrs = []
    if enabled and total_w > 0.0:
        for i in range(len(eligible)):
            li = eligible[i]["feature_index"]
            lmean = eligible[i]["weighted_mean"]
            for k in range(i + 1, len(eligible)):
                ri = eligible[k]["feature_index"]
                rmean = eligible[k]["weighted_mean"]
                cov = 0.0
                lv = 0.0
                rv = 0.0
                for row, w in exposed:
                    dl = row[li] - lmean
                    dr = row[ri] - rmean
                    cov += w * dl * dr
                    lv += w * dl * dl
                    rv += w * dr * dr
                if lv > eps * eps and rv > eps * eps:
                    c = abs(cov / math.sqrt(lv * rv))
                    if c >= max_corr:
                        corrs.append((li, ri, c))
                        union(li, ri)

    groups: dict[int, list[dict[str, Any]]] = {}
    for f in eligible:
        r = find(f["feature_index"])
        groups.setdefault(r, []).append(f)

    collinearity_groups = []
    for grp in groups.values():
        if len(grp) < 2:
            continue
        ranked = sorted(
            grp,
            key=lambda f: (
                -min(
                    f["positive_nonzero_event_count"] / min_pos,
                    f["negative_nonzero_hour_count"] / min_neg,
                ),
                -f["total_nonzero_row_count"],
                f["feature_index"],
            ),
        )
        rep = ranked[0]
        sup = ranked[1:]
        for f in sup:
            f["status"] = "collinear_duplicate"
            f["reasons"].append("collinear_duplicate")
            f["collinear_with"] = rep["feature_name"]
        idx_set = {f["feature_index"] for f in grp}
        max_c = max(c for l, r, c in corrs if l in idx_set and r in idx_set)
        collinearity_groups.append({
            "members": [f["feature_name"] for f in sorted(grp, key=lambda x: x["feature_index"])],
            "representative": rep["feature_name"],
            "suppressed": [f["feature_name"] for f in sup],
            "maximum_absolute_correlation": max_c,
        })

    active_features = [f["feature_name"] for f in features if f["status"] == "active"]
    return {
        "version": policy.get("version", "feature-support-gate/1"),
        "policy": policy,
        "input_feature_count": len(feature_names),
        "active_feature_count": len(active_features),
        "positive_event_count": len(event_intervals),
        "negative_hour_count": len(neg_rows),
        "active_features": active_features,
        "features": features,
        "collinearity_groups": collinearity_groups,
    }


def fit_standardizer(
    neg_rows: list[list[float]],
    event_intervals: list[tuple[list[list[float]], list[float]]],
    feature_count: int,
    active_mask: list[bool],
    clip: float,
) -> tuple[list[float], list[float]]:
    all_rows = list(neg_rows)
    for rows, _ in event_intervals:
        all_rows.extend(rows)
    n = max(1, len(all_rows))
    means = []
    scales = []
    for j in range(feature_count):
        if not active_mask[j]:
            means.append(0.0)
            scales.append(1.0)
            continue
        m = sum(row[j] for row in all_rows) / n
        var = sum((row[j] - m) ** 2 for row in all_rows) / n
        sd = math.sqrt(var)
        means.append(m)
        scales.append(sd if sd > 1e-8 else 1.0)
    return means, scales


def standardize_row(
    row: list[float],
    means: list[float],
    scales: list[float],
    active_mask: list[bool],
    clip: float,
) -> list[float]:
    return [
        0.0 if not active_mask[j] else clamp((row[j] - means[j]) / scales[j], -clip, clip)
        for j in range(len(means))
    ]


# ---------------------------------------------------------------------------
# Linear ridge logistic hazard trainer (BFGS + numerical Hessian covariance)
# ---------------------------------------------------------------------------

def _ridge_obj_grad_stdlib(
    w: list[float],
    neg_z: list[list[float]],
    ev_z: list[tuple[list[list[float]], list[float]]],
    priors: list[float],
    lam: float,
    active_mask: list[bool],
) -> tuple[float, list[float]]:
    d = len(w)
    obj = 0.0
    grad = [0.0] * d

    for z in neg_z:
        lin = w[0]
        for j in range(d - 1):
            lin += w[j + 1] * z[j]
        obj += softplus_scalar(lin)
        p = sigmoid_scalar(lin)
        grad[0] += p
        for j in range(d - 1):
            grad[j + 1] += p * z[j]

    for rows_z, exposures in ev_z:
        a = 0.0
        ps = []
        for z, ex in zip(rows_z, exposures):
            lin = w[0]
            for j in range(d - 1):
                lin += w[j + 1] * z[j]
            a += ex * softplus_scalar(lin)
            ps.append(sigmoid_scalar(lin))
        a = max(a, 1e-12)
        if a > 30.0:
            ev_prob = 1.0
            ratio = 0.0
        else:
            surv = math.exp(-a)
            ev_prob = max(1e-12, 1.0 - surv)
            ratio = surv / ev_prob
        obj -= math.log(ev_prob)
        for z, ex, p in zip(rows_z, exposures, ps):
            coeff = -ratio * ex * p
            grad[0] += coeff
            for j in range(d - 1):
                grad[j + 1] += coeff * z[j]

    for j in range(1, d):
        if not active_mask[j - 1]:
            grad[j] = 0.0
            continue
        diff = w[j] - priors[j]
        obj += 0.5 * lam * diff * diff
        grad[j] += lam * diff

    return obj, grad


def _invert_matrix(mat: list[list[float]]) -> list[list[float]] | None:
    n = len(mat)
    aug = [list(mat[i]) + [1.0 if i == j else 0.0 for j in range(n)] for i in range(n)]
    for col in range(n):
        pivot_row = max(range(col, n), key=lambda r: abs(aug[r][col]))
        if abs(aug[pivot_row][col]) < 1e-12:
            return None
        aug[col], aug[pivot_row] = aug[pivot_row], aug[col]
        piv = aug[col][col]
        aug[col] = [v / piv for v in aug[col]]
        for r in range(n):
            if r == col:
                continue
            factor = aug[r][col]
            if factor != 0.0:
                aug[r] = [aug[r][c] - factor * aug[col][c] for c in range(2 * n)]
    return [row[n:] for row in aug]


def train_ridge_model(
    neg_rows: list[list[float]],
    event_intervals: list[tuple[list[list[float]], list[float]]],
    feature_names: list[str],
    hyperparams: dict[str, Any],
    priors_dict: dict[str, float],
    support_policy: dict[str, Any],
    backend_name: str,
    backend_mod: Any,
) -> dict[str, Any]:
    feature_count = len(feature_names)
    support = assess_feature_support(neg_rows, event_intervals, feature_names, support_policy)
    active_mask = [f["status"] == "active" for f in support["features"]]
    clip = float(hyperparams.get("standardized_feature_clip", 3.0))
    lam = float(hyperparams.get("lambda", 2.0))
    grad_tol = float(hyperparams.get("gradient_tolerance", 1e-5))
    obj_tol = float(hyperparams.get("objective_tolerance", 1e-10))
    hess_step = float(hyperparams.get("hessian_step", 1e-4))
    max_iter = int(hyperparams.get("max_iterations", 2500))

    means, scales = fit_standardizer(neg_rows, event_intervals, feature_count, active_mask, clip)
    neg_z = [standardize_row(r, means, scales, active_mask, clip) for r in neg_rows]
    ev_z = [
        ([standardize_row(r, means, scales, active_mask, clip) for r in rows], list(exps))
        for rows, exps in event_intervals
    ]

    raw_priors = [0.0] + [float(priors_dict.get(name, 0.0)) for name in feature_names]
    priors = [0.0] + [
        (raw_priors[j + 1] * scales[j] if active_mask[j] else 0.0)
        for j in range(feature_count)
    ]

    total_exp = len(neg_z) + sum(sum(exps) for _, exps in ev_z)
    base_rate = clamp(len(ev_z) / max(1.0, total_exp), 1e-5, 0.5)
    d = feature_count + 1
    w = [math.log(base_rate / (1.0 - base_rate))] + [priors[j] for j in range(1, d)]

    # Fast NumPy vectorized objective/gradient when numpy is available (unless stdlib explicitly requested)
    use_numpy = False
    np_mod = None
    if backend_name != "python-stdlib-cpu":
        try:
            import numpy as _np  # type: ignore

            use_numpy = True
            np_mod = _np
        except ImportError:
            use_numpy = False
    actual_backend = "python-numpy-cpu" if use_numpy else "python-stdlib-cpu"

    if use_numpy and np_mod is not None:
        neg_arr = np_mod.asarray(neg_z, dtype=np_mod.float64) if neg_z else np_mod.zeros((0, feature_count), dtype=np_mod.float64)
        ev_arrs = [
            (np_mod.asarray(rz, dtype=np_mod.float64), np_mod.asarray(exps, dtype=np_mod.float64))
            for rz, exps in ev_z
        ]
        prior_arr = np_mod.asarray(priors, dtype=np_mod.float64)
        active_arr = np_mod.asarray([True] + active_mask, dtype=bool)

        def eval_obj_grad(wv: list[float]) -> tuple[float, list[float]]:
            wa = np_mod.asarray(wv, dtype=np_mod.float64)
            obj = 0.0
            grad = np_mod.zeros(d, dtype=np_mod.float64)
            if neg_arr.shape[0] > 0:
                lin = wa[0] + neg_arr @ wa[1:]
                sp = np_mod.logaddexp(0.0, lin)
                obj += float(np_mod.sum(sp))
                p = 1.0 / (1.0 + np_mod.exp(-np_mod.clip(lin, -500.0, 500.0)))
                grad[0] += float(np_mod.sum(p))
                grad[1:] += p @ neg_arr
            for rz, ex in ev_arrs:
                lin = wa[0] + rz @ wa[1:]
                sp = np_mod.logaddexp(0.0, lin)
                a = max(float(np_mod.sum(ex * sp)), 1e-12)
                if a > 30.0:
                    ev_prob = 1.0
                    ratio = 0.0
                else:
                    surv = math.exp(-a)
                    ev_prob = max(1e-12, 1.0 - surv)
                    ratio = surv / ev_prob
                obj -= math.log(ev_prob)
                p = 1.0 / (1.0 + np_mod.exp(-np_mod.clip(lin, -500.0, 500.0)))
                coeff = -ratio * ex * p
                grad[0] += float(np_mod.sum(coeff))
                grad[1:] += coeff @ rz
            diff = wa[1:] - prior_arr[1:]
            mask_f = active_arr[1:]
            obj += float(0.5 * lam * np_mod.sum((diff * mask_f) ** 2))
            grad[1:] = np_mod.where(mask_f, grad[1:] + lam * diff, 0.0)
            return obj, grad.tolist()
    else:
        def eval_obj_grad(wv: list[float]) -> tuple[float, list[float]]:
            return _ridge_obj_grad_stdlib(wv, neg_z, ev_z, priors, lam, active_mask)

    # BFGS with Armijo backtracking
    h_inv = [[1.0 if i == j else 0.0 for j in range(d)] for i in range(d)]
    obj, grad = eval_obj_grad(w)
    converged = False
    stop_reason = "max_iterations"
    iterations = 0

    for it in range(1, max_iter + 1):
        iterations = it
        gnorm = math.sqrt(sum(g * g for g in grad))
        if gnorm <= grad_tol:
            converged = True
            stop_reason = "gradient_tolerance"
            break
        direction = [-sum(h_inv[i][j] * grad[j] for j in range(d)) for i in range(d)]
        directional = sum(grad[i] * direction[i] for i in range(d))
        if directional >= 0.0:
            h_inv = [[1.0 if i == j else 0.0 for j in range(d)] for i in range(d)]
            direction = [-g for g in grad]
            directional = -sum(g * g for g in grad)
        step = 1.0
        next_w = w
        next_obj = obj
        next_grad = grad
        accepted = False
        for _ in range(30):
            cand_w = [w[i] + step * direction[i] for i in range(d)]
            for j in range(1, d):
                if not active_mask[j - 1]:
                    cand_w[j] = 0.0
            cand_obj, cand_grad = eval_obj_grad(cand_w)
            if math.isfinite(cand_obj) and cand_obj <= obj + 1e-4 * step * directional:
                next_w, next_obj, next_grad = cand_w, cand_obj, cand_grad
                accepted = True
                break
            step *= 0.5
        if not accepted:
            stop_reason = "line_search_failed"
            break
        s = [next_w[i] - w[i] for i in range(d)]
        y = [next_grad[i] - grad[i] for i in range(d)]
        sy = sum(s[i] * y[i] for i in range(d))
        obj_delta = abs(obj - next_obj)
        w, obj, grad = next_w, next_obj, next_grad
        next_gnorm = math.sqrt(sum(g * g for g in grad))
        if next_gnorm <= grad_tol:
            converged = True
            stop_reason = "gradient_tolerance"
            break
        if obj_delta <= obj_tol and next_gnorm <= grad_tol * 10.0:
            converged = True
            stop_reason = "objective_tolerance"
            break
        if sy > 1e-12:
            rho = 1.0 / sy
            hy = [sum(h_inv[i][j] * y[j] for j in range(d)) for i in range(d)]
            yhy = sum(y[i] * hy[i] for i in range(d))
            for i in range(d):
                for j in range(d):
                    h_inv[i][j] = (
                        h_inv[i][j]
                        + (sy + yhy) * rho * rho * s[i] * s[j]
                        - rho * (hy[i] * s[j] + s[i] * hy[j])
                    )

    # Observed numerical Hessian on active indices for covariance
    active_indices = [0] + [j + 1 for j in range(feature_count) if active_mask[j]]
    k_act = len(active_indices)
    hess = [[0.0] * k_act for _ in range(k_act)]
    for ai, idx in enumerate(active_indices):
        wp = list(w)
        wm = list(w)
        wp[idx] += hess_step
        wm[idx] -= hess_step
        _, gp = eval_obj_grad(wp)
        _, gm = eval_obj_grad(wm)
        for bi, bidx in enumerate(active_indices):
            hess[ai][bi] = (gp[bidx] - gm[bidx]) / (2.0 * hess_step)
    for i in range(k_act):
        for j in range(i + 1, k_act):
            avg = 0.5 * (hess[i][j] + hess[j][i])
            hess[i][j] = avg
            hess[j][i] = avg
    inv_act = _invert_matrix(hess)
    covariance = None
    covariance_diag = None
    if inv_act is not None:
        covariance = [[0.0] * d for _ in range(d)]
        for ai, i_idx in enumerate(active_indices):
            for bi, j_idx in enumerate(active_indices):
                covariance[i_idx][j_idx] = inv_act[ai][bi]
        covariance_diag = [max(0.0, covariance[i][i]) for i in range(d)]

    gnorm = math.sqrt(sum(g * g for g in grad))
    return {
        "architecture": RIDGE_ARCH,
        "family": "ridge_logistic_discrete_time_hazard",
        "feature_transform": {
            "version": "winsorized-zscore/1",
            "standardized_feature_clip": clip,
            "mean": means,
            "scale": scales,
            "active_mask": active_mask,
        },
        "parameters": {
            "intercept": w[0],
            "weights": w[1:],
            "covariance": covariance,
            "covariance_diagonal": covariance_diag,
        },
        "feature_support": support,
        "converged": converged,
        "stop_reason": stop_reason,
        "iterations": iterations,
        "objective": obj,
        "gradient_norm": gnorm,
        "lambda": lam,
        "uncertainty": (
            {"status": "available", "method": "inverse_observed_numerical_hessian"}
            if covariance is not None
            else {"status": "unavailable", "reason": "hessian_singular"}
        ),
        "event_count": len(event_intervals),
        "example_count": len(neg_rows) + len(event_intervals),
        "backend_name": actual_backend,
    }


# ---------------------------------------------------------------------------
# MLP tabular hazard trainer (PyTorch / JAX / NumPy / Stdlib)
# ---------------------------------------------------------------------------

def _activate_scalar(v: float, act: str) -> float:
    if act == "linear":
        return v
    if act == "relu":
        return v if v > 0.0 else 0.0
    if act == "tanh":
        return math.tanh(v)
    if act == "silu":
        return v * sigmoid_scalar(v)
    if act == "gelu":
        c = math.sqrt(2.0 / math.pi)
        return 0.5 * v * (1.0 + math.tanh(c * (v + 0.044715 * v * v * v)))
    raise ValueError(f"Unsupported activation: {act}")


def _mlp_forward_single(layers: list[dict[str, Any]], x: list[float]) -> float:
    vec = x
    for layer in layers:
        w = layer["weights"]
        b = layer["bias"]
        act = layer["activation"]
        nxt = []
        for o in range(len(b)):
            s = b[o]
            row = w[o]
            for i in range(len(row)):
                s += row[i] * vec[i]
            nxt.append(_activate_scalar(s, act))
        vec = nxt
    return vec[0]


def _train_single_mlp_torch(
    neg_z: list[list[float]],
    ev_z: list[tuple[list[list[float]], list[float]]],
    in_dim: int,
    hidden_dims: list[int],
    activation: str,
    epochs: int,
    lr: float,
    weight_decay: float,
    base_logit: float,
    seed: int,
    torch_mod: Any,
    backend_name: str,
) -> tuple[list[dict[str, Any]], float]:
    device = "cuda" if backend_name == "pytorch-cuda" else ("mps" if backend_name == "pytorch-mps" else "cpu")
    torch_mod.manual_seed(seed)
    dims = [in_dim] + list(hidden_dims) + [1]
    linears = []
    for i in range(len(dims) - 1):
        lin = torch_mod.nn.Linear(dims[i], dims[i + 1]).to(device=device, dtype=torch_mod.float64 if device == "cpu" else torch_mod.float32)
        torch_mod.nn.init.xavier_uniform_(lin.weight, gain=0.5)
        torch_mod.nn.init.zeros_(lin.bias)
        linears.append(lin)
    with torch_mod.no_grad():
        linears[-1].bias.fill_(base_logit)
    net = torch_mod.nn.ModuleList(linears)
    dtype = linears[0].weight.dtype

    neg_t = torch_mod.tensor(neg_z, dtype=dtype, device=device) if neg_z else torch_mod.zeros((0, in_dim), dtype=dtype, device=device)
    ev_tensors = [
        (
            torch_mod.tensor(rz, dtype=dtype, device=device),
            torch_mod.tensor(exps, dtype=dtype, device=device),
        )
        for rz, exps in ev_z
    ]

    def apply_act(t: Any) -> Any:
        if activation == "relu":
            return torch_mod.relu(t)
        if activation == "tanh":
            return torch_mod.tanh(t)
        if activation == "silu":
            return torch_mod.nn.functional.silu(t)
        if activation == "gelu":
            return torch_mod.nn.functional.gelu(t, approximate="tanh")
        return t

    def forward(x: Any) -> Any:
        h = x
        for i, lin in enumerate(net):
            h = lin(h)
            if i < len(net) - 1:
                h = apply_act(h)
        return h.squeeze(-1)

    opt = torch_mod.optim.AdamW(net.parameters(), lr=lr, weight_decay=weight_decay)
    last_loss = 0.0
    for _ in range(epochs):
        opt.zero_grad()
        loss = torch_mod.zeros((), dtype=dtype, device=device)
        if neg_t.shape[0] > 0:
            loss = loss + torch_mod.nn.functional.softplus(forward(neg_t)).sum()
        for rz_t, ex_t in ev_tensors:
            a = (ex_t * torch_mod.nn.functional.softplus(forward(rz_t))).sum().clamp(min=1e-9)
            ev_prob = (1.0 - torch_mod.exp(-a)).clamp(min=1e-9)
            loss = loss - torch_mod.log(ev_prob)
        loss.backward()
        torch_mod.nn.utils.clip_grad_norm_(net.parameters(), 10.0)
        opt.step()
        last_loss = float(loss.detach().cpu().item())

    layers = []
    for i, lin in enumerate(net):
        layers.append({
            "weights": lin.weight.detach().cpu().to(torch_mod.float64).tolist(),
            "bias": lin.bias.detach().cpu().to(torch_mod.float64).tolist(),
            "activation": "linear" if i == len(net) - 1 else activation,
        })
    return layers, last_loss


def _train_single_mlp_numpy(
    neg_z: list[list[float]],
    ev_z: list[tuple[list[list[float]], list[float]]],
    in_dim: int,
    hidden_dims: list[int],
    activation: str,
    epochs: int,
    lr: float,
    weight_decay: float,
    base_logit: float,
    seed: int,
    np_mod: Any,
) -> tuple[list[dict[str, Any]], float]:
    rng = np_mod.random.default_rng(seed)
    dims = [in_dim] + list(hidden_dims) + [1]
    weights = []
    biases = []
    for i in range(len(dims) - 1):
        fan_in, fan_out = dims[i], dims[i + 1]
        limit = math.sqrt(6.0 / (fan_in + fan_out)) * 0.5
        weights.append(rng.uniform(-limit, limit, size=(fan_out, fan_in)).astype(np_mod.float64))
        b = np_mod.zeros((fan_out,), dtype=np_mod.float64)
        if i == len(dims) - 2:
            b[0] = base_logit
        biases.append(b)

    # Concatenate all rows into a single matrix so forward/backward is ONE batched pass per epoch
    all_rows = list(neg_z)
    n_neg = len(neg_z)
    ev_slices = []
    ev_exps = []
    cursor = n_neg
    for rz, exps in ev_z:
        all_rows.extend(rz)
        ev_slices.append((cursor, cursor + len(rz)))
        ev_exps.append(np_mod.asarray(exps, dtype=np_mod.float64))
        cursor += len(rz)
    x_all = np_mod.asarray(all_rows, dtype=np_mod.float64) if all_rows else np_mod.zeros((0, in_dim), dtype=np_mod.float64)

    def act_fwd_bwd(z: Any, act: str) -> tuple[Any, Any]:
        if act == "linear":
            return z, np_mod.ones_like(z)
        if act == "relu":
            return np_mod.maximum(0.0, z), (z > 0.0).astype(np_mod.float64)
        if act == "tanh":
            t = np_mod.tanh(z)
            return t, 1.0 - t * t
        if act == "silu":
            s = 1.0 / (1.0 + np_mod.exp(-np_mod.clip(z, -500.0, 500.0)))
            return z * s, s * (1.0 + z * (1.0 - s))
        if act == "gelu":
            c = math.sqrt(2.0 / math.pi)
            inner = c * (z + 0.044715 * z * z * z)
            th = np_mod.tanh(inner)
            sech2 = 1.0 - th * th
            dt = c * (1.0 + 3.0 * 0.044715 * z * z)
            return 0.5 * z * (1.0 + th), 0.5 * (1.0 + th) + 0.5 * z * sech2 * dt
        raise ValueError(f"Unsupported activation: {act}")

    # AdamW state
    mw = [np_mod.zeros_like(w) for w in weights]
    vw = [np_mod.zeros_like(w) for w in weights]
    mb = [np_mod.zeros_like(b) for b in biases]
    vb = [np_mod.zeros_like(b) for b in biases]
    beta1, beta2, eps = 0.9, 0.999, 1e-8
    n_layers = len(weights)
    last_loss = 0.0

    for ep in range(1, epochs + 1):
        # Forward
        h_in = [x_all]
        act_derivs = []
        h = x_all
        for i in range(n_layers):
            z = h @ weights[i].T + biases[i]
            act = "linear" if i == n_layers - 1 else activation
            h, deriv = act_fwd_bwd(z, act)
            act_derivs.append(deriv)
            h_in.append(h)
        logits = h[:, 0]
        sp = np_mod.logaddexp(0.0, logits)
        probs = 1.0 / (1.0 + np_mod.exp(-np_mod.clip(logits, -500.0, 500.0)))

        d_logits = np_mod.zeros_like(logits)
        loss = 0.0
        if n_neg > 0:
            loss += float(np_mod.sum(sp[:n_neg]))
            d_logits[:n_neg] = probs[:n_neg]
        for (start, end), ex in zip(ev_slices, ev_exps):
            a = max(float(np_mod.sum(ex * sp[start:end])), 1e-12)
            if a > 30.0:
                ev_prob = 1.0
                ratio = 0.0
            else:
                surv = math.exp(-a)
                ev_prob = max(1e-12, 1.0 - surv)
                ratio = surv / ev_prob
            loss -= math.log(ev_prob)
            d_logits[start:end] = -ratio * ex * probs[start:end]

        for i in range(n_layers):
            loss += float(0.5 * weight_decay * np_mod.sum(weights[i] ** 2))
        last_loss = loss

        # Backward
        delta = d_logits[:, None]
        gw = [None] * n_layers
        gb = [None] * n_layers
        for i in range(n_layers - 1, -1, -1):
            delta = delta * act_derivs[i]
            gw[i] = delta.T @ h_in[i] + weight_decay * weights[i]
            gb[i] = np_mod.sum(delta, axis=0)
            if i > 0:
                delta = delta @ weights[i]

        # Global gradient clipping for stability
        gnorm = math.sqrt(
            sum(float(np_mod.sum(g * g)) for g in gw)
            + sum(float(np_mod.sum(g * g)) for g in gb)
        )
        scale_g = 10.0 / gnorm if gnorm > 10.0 else 1.0
        b1_corr = 1.0 - beta1 ** ep
        b2_corr = 1.0 - beta2 ** ep
        for i in range(n_layers):
            gwi = gw[i] * scale_g
            gbi = gb[i] * scale_g
            mw[i] = beta1 * mw[i] + (1.0 - beta1) * gwi
            vw[i] = beta2 * vw[i] + (1.0 - beta2) * (gwi * gwi)
            mb[i] = beta1 * mb[i] + (1.0 - beta1) * gbi
            vb[i] = beta2 * vb[i] + (1.0 - beta2) * (gbi * gbi)
            weights[i] -= lr * (mw[i] / b1_corr) / (np_mod.sqrt(vw[i] / b2_corr) + eps)
            biases[i] -= lr * (mb[i] / b1_corr) / (np_mod.sqrt(vb[i] / b2_corr) + eps)

    layers = [
        {
            "weights": weights[i].tolist(),
            "bias": biases[i].tolist(),
            "activation": "linear" if i == n_layers - 1 else activation,
        }
        for i in range(n_layers)
    ]
    return layers, last_loss


def _train_single_mlp_stdlib(
    neg_z: list[list[float]],
    ev_z: list[tuple[list[list[float]], list[float]]],
    in_dim: int,
    hidden_dims: list[int],
    activation: str,
    epochs: int,
    lr: float,
    weight_decay: float,
    base_logit: float,
    seed: int,
) -> tuple[list[dict[str, Any]], float]:
    # Pure stdlib fallback for environments without numpy/torch/jax
    rng = random.Random(seed)
    dims = [in_dim] + list(hidden_dims) + [1]
    weights = []
    biases = []
    for i in range(len(dims) - 1):
        fan_in, fan_out = dims[i], dims[i + 1]
        limit = math.sqrt(6.0 / (fan_in + fan_out)) * 0.5
        weights.append([[rng.uniform(-limit, limit) for _ in range(fan_in)] for _ in range(fan_out)])
        biases.append([base_logit if i == len(dims) - 2 else 0.0 for _ in range(fan_out)])

    n_layers = len(weights)

    def act_d(v: float, act: str) -> tuple[float, float]:
        if act == "linear":
            return v, 1.0
        if act == "relu":
            return (v, 1.0) if v > 0.0 else (0.0, 0.0)
        if act == "tanh":
            t = math.tanh(v)
            return t, 1.0 - t * t
        if act == "silu":
            s = sigmoid_scalar(v)
            return v * s, s * (1.0 + v * (1.0 - s))
        c = math.sqrt(2.0 / math.pi)
        th = math.tanh(c * (v + 0.044715 * v * v * v))
        return 0.5 * v * (1.0 + th), 0.5 * (1.0 + th) + 0.5 * v * (1.0 - th * th) * c * (1.0 + 3.0 * 0.044715 * v * v)

    mw = [[[0.0] * len(r) for r in w] for w in weights]
    vw = [[[0.0] * len(r) for r in w] for w in weights]
    mb = [[0.0] * len(b) for b in biases]
    vb = [[0.0] * len(b) for b in biases]
    last_loss = 0.0

    for ep in range(1, min(epochs, 120) + 1):
        gw = [[[weight_decay * weights[i][o][k] for k in range(len(weights[i][o]))] for o in range(len(weights[i]))] for i in range(n_layers)]
        gb = [[0.0] * len(biases[i]) for i in range(n_layers)]
        loss = sum(0.5 * weight_decay * v * v for w in weights for r in w for v in r)

        def accum(x: list[float], d_out: float) -> None:
            hs = [x]
            ds = []
            cur = x
            for i in range(n_layers):
                act = "linear" if i == n_layers - 1 else activation
                nxt = []
                dr = []
                for o in range(len(biases[i])):
                    z = biases[i][o] + sum(weights[i][o][k] * cur[k] for k in range(len(cur)))
                    a_val, a_der = act_d(z, act)
                    nxt.append(a_val)
                    dr.append(a_der)
                hs.append(nxt)
                ds.append(dr)
                cur = nxt
            delta = [d_out]
            for i in range(n_layers - 1, -1, -1):
                delta = [delta[o] * ds[i][o] for o in range(len(delta))]
                prev_h = hs[i]
                for o in range(len(delta)):
                    gb[i][o] += delta[o]
                    for k in range(len(prev_h)):
                        gw[i][o][k] += delta[o] * prev_h[k]
                if i > 0:
                    prev_d = [0.0] * len(prev_h)
                    for o in range(len(delta)):
                        for k in range(len(prev_h)):
                            prev_d[k] += delta[o] * weights[i][o][k]
                    delta = prev_d

        for x in neg_z:
            logit = _mlp_forward_single(
                [{"weights": weights[i], "bias": biases[i], "activation": "linear" if i == n_layers - 1 else activation} for i in range(n_layers)],
                x,
            )
            loss += softplus_scalar(logit)
            accum(x, sigmoid_scalar(logit))

        for rz, exps in ev_z:
            layers_tmp = [{"weights": weights[i], "bias": biases[i], "activation": "linear" if i == n_layers - 1 else activation} for i in range(n_layers)]
            logits = [_mlp_forward_single(layers_tmp, x) for x in rz]
            a = max(sum(ex * softplus_scalar(l) for l, ex in zip(logits, exps)), 1e-12)
            surv = 0.0 if a > 30.0 else math.exp(-a)
            ev_prob = max(1e-12, 1.0 - surv)
            ratio = surv / ev_prob
            loss -= math.log(ev_prob)
            for x, l, ex in zip(rz, logits, exps):
                accum(x, -ratio * ex * sigmoid_scalar(l))

        last_loss = loss
        b1_c = 1.0 - 0.9 ** ep
        b2_c = 1.0 - 0.999 ** ep
        for i in range(n_layers):
            for o in range(len(biases[i])):
                mb[i][o] = 0.9 * mb[i][o] + 0.1 * gb[i][o]
                vb[i][o] = 0.999 * vb[i][o] + 0.001 * gb[i][o] * gb[i][o]
                biases[i][o] -= lr * (mb[i][o] / b1_c) / (math.sqrt(vb[i][o] / b2_c) + 1e-8)
                for k in range(len(weights[i][o])):
                    g = gw[i][o][k]
                    mw[i][o][k] = 0.9 * mw[i][o][k] + 0.1 * g
                    vw[i][o][k] = 0.999 * vw[i][o][k] + 0.001 * g * g
                    weights[i][o][k] -= lr * (mw[i][o][k] / b1_c) / (math.sqrt(vw[i][o][k] / b2_c) + 1e-8)

    layers = [
        {"weights": weights[i], "bias": biases[i], "activation": "linear" if i == n_layers - 1 else activation}
        for i in range(n_layers)
    ]
    return layers, last_loss


def _train_single_mlp_jax(
    neg_z: list[list[float]],
    ev_z: list[tuple[list[list[float]], list[float]]],
    in_dim: int,
    hidden_dims: list[int],
    activation: str,
    epochs: int,
    lr: float,
    weight_decay: float,
    base_logit: float,
    seed: int,
    jax_mod: Any,
) -> tuple[list[dict[str, Any]], float]:
    import jax.numpy as jnp  # type: ignore

    key = jax_mod.random.PRNGKey(seed)
    dims = [in_dim] + list(hidden_dims) + [1]
    params = []
    for i in range(len(dims) - 1):
        key, sub = jax_mod.random.split(key)
        fan_in, fan_out = dims[i], dims[i + 1]
        limit = math.sqrt(6.0 / (fan_in + fan_out)) * 0.5
        w = jax_mod.random.uniform(sub, shape=(fan_out, fan_in), minval=-limit, maxval=limit)
        b = jnp.full((fan_out,), base_logit if i == len(dims) - 2 else 0.0)
        params.append((w, b))

    all_rows = list(neg_z)
    n_neg = len(neg_z)
    ev_slices = []
    ev_exps = []
    cursor = n_neg
    for rz, exps in ev_z:
        all_rows.extend(rz)
        ev_slices.append((cursor, cursor + len(rz)))
        ev_exps.append(jnp.asarray(exps))
        cursor += len(rz)
    x_all = jnp.asarray(all_rows) if all_rows else jnp.zeros((0, in_dim))

    def apply_act(z: Any) -> Any:
        if activation == "relu":
            return jax_mod.nn.relu(z)
        if activation == "tanh":
            return jnp.tanh(z)
        if activation == "silu":
            return jax_mod.nn.silu(z)
        if activation == "gelu":
            return jax_mod.nn.gelu(z, approximate=True)
        return z

    def loss_fn(p: list[tuple[Any, Any]]) -> Any:
        h = x_all
        for i, (w, b) in enumerate(p):
            h = h @ w.T + b
            if i < len(p) - 1:
                h = apply_act(h)
        logits = h[:, 0]
        sp = jax_mod.nn.softplus(logits)
        loss = jnp.sum(sp[:n_neg]) if n_neg > 0 else jnp.asarray(0.0)
        for (st, en), ex in zip(ev_slices, ev_exps):
            a = jnp.maximum(jnp.sum(ex * sp[st:en]), 1e-9)
            ev_prob = jnp.maximum(1.0 - jnp.exp(-a), 1e-9)
            loss = loss - jnp.log(ev_prob)
        for w, _ in p:
            loss = loss + 0.5 * weight_decay * jnp.sum(w * w)
        return loss

    val_and_grad = jax_mod.jit(jax_mod.value_and_grad(loss_fn))
    m_state = [(jnp.zeros_like(w), jnp.zeros_like(b)) for w, b in params]
    v_state = [(jnp.zeros_like(w), jnp.zeros_like(b)) for w, b in params]
    last_loss = 0.0
    for ep in range(1, epochs + 1):
        loss_val, grads = val_and_grad(params)
        last_loss = float(loss_val)
        b1_c = 1.0 - 0.9 ** ep
        b2_c = 1.0 - 0.999 ** ep
        new_params = []
        new_m = []
        new_v = []
        for (w, b), (gw, gb), (mw, mb), (vw, vb) in zip(params, grads, m_state, v_state):
            mw = 0.9 * mw + 0.1 * gw
            vw = 0.999 * vw + 0.001 * gw * gw
            mb = 0.9 * mb + 0.1 * gb
            vb = 0.999 * vb + 0.001 * gb * gb
            w = w - lr * (mw / b1_c) / (jnp.sqrt(vw / b2_c) + 1e-8)
            b = b - lr * (mb / b1_c) / (jnp.sqrt(vb / b2_c) + 1e-8)
            new_params.append((w, b))
            new_m.append((mw, mb))
            new_v.append((vw, vb))
        params, m_state, v_state = new_params, new_m, new_v

    n_layers = len(params)
    layers = [
        {
            "weights": params[i][0].tolist(),
            "bias": params[i][1].tolist(),
            "activation": "linear" if i == n_layers - 1 else activation,
        }
        for i in range(n_layers)
    ]
    return layers, last_loss


def train_mlp_model(
    neg_rows: list[list[float]],
    event_intervals: list[tuple[list[list[float]], list[float]]],
    feature_names: list[str],
    hyperparams: dict[str, Any],
    support_policy: dict[str, Any],
    hidden_dims: list[int],
    activation: str,
    epochs: int,
    lr: float,
    weight_decay: float,
    ensemble_size: int,
    seed: int,
    backend_name: str,
    backend_mod: Any,
) -> dict[str, Any]:
    feature_count = len(feature_names)
    support = assess_feature_support(neg_rows, event_intervals, feature_names, support_policy)
    active_mask = [f["status"] == "active" for f in support["features"]]
    clip = float(hyperparams.get("standardized_feature_clip", 3.0))
    means, scales = fit_standardizer(neg_rows, event_intervals, feature_count, active_mask, clip)
    neg_z = [standardize_row(r, means, scales, active_mask, clip) for r in neg_rows]
    ev_z = [
        ([standardize_row(r, means, scales, active_mask, clip) for r in rows], list(exps))
        for rows, exps in event_intervals
    ]
    total_exp = len(neg_z) + sum(sum(exps) for _, exps in ev_z)
    base_rate = clamp(len(ev_z) / max(1.0, total_exp), 1e-5, 0.5)
    base_logit = math.log(base_rate / (1.0 - base_rate))

    members = []
    losses = []
    actual_backend = backend_name
    for m_idx in range(max(1, ensemble_size)):
        m_seed = seed + m_idx * 101
        if backend_name.startswith("pytorch-"):
            actual_backend = backend_name
            layers, loss = _train_single_mlp_torch(
                neg_z, ev_z, feature_count, hidden_dims, activation,
                epochs, lr, weight_decay, base_logit, m_seed, backend_mod, backend_name,
            )
        elif backend_name.startswith("jax-"):
            actual_backend = backend_name
            layers, loss = _train_single_mlp_jax(
                neg_z, ev_z, feature_count, hidden_dims, activation,
                epochs, lr, weight_decay, base_logit, m_seed, backend_mod,
            )
        elif backend_name == "python-stdlib-cpu":
            actual_backend = "python-stdlib-cpu"
            layers, loss = _train_single_mlp_stdlib(
                neg_z, ev_z, feature_count, hidden_dims, activation,
                epochs, lr, weight_decay, base_logit, m_seed,
            )
        else:
            try:
                import numpy as _np  # type: ignore

                actual_backend = "python-numpy-cpu"
                layers, loss = _train_single_mlp_numpy(
                    neg_z, ev_z, feature_count, hidden_dims, activation,
                    epochs, lr, weight_decay, base_logit, m_seed, _np,
                )
            except ImportError:
                actual_backend = "python-stdlib-cpu"
                layers, loss = _train_single_mlp_stdlib(
                    neg_z, ev_z, feature_count, hidden_dims, activation,
                    epochs, lr, weight_decay, base_logit, m_seed,
                )
        members.append({"layers": layers})
        losses.append(loss)

    has_ensemble = len(members) >= 2
    return {
        "architecture": MLP_ARCH,
        "family": "mlp_tabular_discrete_time_hazard",
        "feature_transform": {
            "version": "winsorized-zscore/1",
            "standardized_feature_clip": clip,
            "mean": means,
            "scale": scales,
            "active_mask": active_mask,
        },
        "parameters": {
            "layers": members[0]["layers"],
            "ensemble": members if has_ensemble else None,
        },
        "feature_support": support,
        "converged": all(math.isfinite(l) for l in losses),
        "stop_reason": "epochs_completed",
        "iterations": epochs,
        "objective": sum(losses) / len(losses),
        "gradient_norm": None,
        "lambda": weight_decay,
        "uncertainty": (
            {"status": "available", "method": "mlp_ensemble_logit_spread", "ensemble_size": len(members)}
            if has_ensemble
            else {"status": "unavailable", "reason": "single_mlp_without_ensemble"}
        ),
        "event_count": len(event_intervals),
        "example_count": len(neg_rows) + len(event_intervals),
        "backend_name": actual_backend,
    }


# ---------------------------------------------------------------------------
# Portable inference + authority timing conditioning (exact JS parity)
# ---------------------------------------------------------------------------

def predict_fitted_hazard(fitted: dict[str, Any], row: list[float]) -> float:
    ft = fitted["feature_transform"]
    z = standardize_row(row, ft["mean"], ft["scale"], ft["active_mask"], ft["standardized_feature_clip"])
    params = fitted["parameters"]
    if fitted["architecture"] == RIDGE_ARCH:
        lin = params["intercept"] + sum(w * v for w, v in zip(params["weights"], z))
        return sigmoid_scalar(lin)
    ens = params.get("ensemble")
    if ens and len(ens) >= 2:
        logits = [_mlp_forward_single(m["layers"], z) for m in ens]
        return sigmoid_scalar(sum(logits) / len(logits))
    return sigmoid_scalar(_mlp_forward_single(params["layers"], z))


def apply_authority_timing_mixture(
    hazard_entries: list[dict[str, Any]],
    allocation_entries: list[dict[str, Any]],
    asserted_range: dict[str, str],
    prior_reliability: float,
    baseline_power: float,
) -> list[dict[str, Any]]:
    # Base first-event mass
    surv = 1.0
    base_mass = []
    for e in hazard_entries:
        m = surv * clamp(e["hazard"], 0.0, 1.0)
        surv -= m
        base_mass.append(m)

    horizon_start = parse_iso(hazard_entries[0]["start"]).timestamp() * 1000.0
    rem_start = max(horizon_start, parse_iso(asserted_range["start"]).timestamp() * 1000.0)
    rem_end = parse_iso(asserted_range["end"]).timestamp() * 1000.0
    dur = rem_end - rem_start
    if dur <= 0.0:
        auth_mass = [0.0] * len(hazard_entries)
    else:
        def ov(e: dict[str, Any]) -> tuple[float, float, float, float, float]:
            es = parse_iso(e["start"]).timestamp() * 1000.0
            ee = parse_iso(e["end"]).timestamp() * 1000.0
            s = max(es, rem_start)
            en = min(ee, rem_end)
            return es, ee, s, en, max(0.0, en - s)

        intervals = []
        for e in allocation_entries:
            es, ee, s, en, d_ov = ov(e)
            if d_ov > 0.0:
                intervals.append((es, ee, s, en, d_ov, e["hazard"]))
        intervals.sort(key=lambda t: (t[2], t[3]))
        cursor = rem_start
        complete = True
        for es, ee, s, en, _, _ in intervals:
            if ee <= es or abs(s - cursor) > 1e-3:
                complete = False
                break
            cursor = en
        if not complete or abs(cursor - rem_end) > 1e-3:
            auth_mass = [ov(e)[4] / dur for e in hazard_entries]
        else:
            s_alloc = 1.0
            weighted = []
            for es, ee, s, en, d_ov, hz in intervals:
                frac = d_ov / (ee - es)
                h_c = clamp(hz, 0.0, 1.0)
                eff_h = (1.0 if frac > 0.0 else 0.0) if h_c >= 1.0 else clamp(-math.expm1(frac * math.log1p(-h_c)), 0.0, 1.0)
                bm = s_alloc * eff_h
                s_alloc = max(0.0, s_alloc - bm)
                weighted.append((s, en, d_ov, d_ov / dur, bm))
            b_tot = sum(w[4] for w in weighted)
            if b_tot <= EPSILON:
                alloc_m = [(s, en, d_ov, um) for s, en, d_ov, um, _ in weighted]
            else:
                raw_w = [
                    um * (max(EPSILON, (bm / b_tot) / um) ** baseline_power)
                    for _, _, _, um, bm in weighted
                ]
                raw_tot = sum(raw_w)
                if raw_tot <= EPSILON:
                    alloc_m = [(s, en, d_ov, um) for s, en, d_ov, um, _ in weighted]
                else:
                    alloc_m = [
                        (s, en, d_ov, rw / raw_tot)
                        for (s, en, d_ov, _, _), rw in zip(weighted, raw_w)
                    ]
            auth_mass = []
            for e in hazard_entries:
                _, _, os_, oe_, od = ov(e)
                if od <= 0.0:
                    auth_mass.append(0.0)
                else:
                    val = 0.0
                    for a_s, a_e, a_d, a_m in alloc_m:
                        o_len = max(0.0, min(oe_, a_e) - max(os_, a_s))
                        val += a_m * (o_len / a_d)
                    auth_mass.append(val)

    mixed_mass = [
        (1.0 - prior_reliability) * bm + prior_reliability * am
        for bm, am in zip(base_mass, auth_mass)
    ]
    rem = 1.0
    out = []
    for e, m in zip(hazard_entries, mixed_mass):
        mc = clamp(m, 0.0, rem)
        hz = 0.0 if rem <= EPSILON else clamp(mc / rem, 0.0, 1.0)
        rem = max(0.0, rem - mc)
        out.append({**e, "hazard": hz})
    return out


# ---------------------------------------------------------------------------
# Diagnostics, walk-forward evaluation & 28-horizon calibration profiles
# ---------------------------------------------------------------------------

def wilson_interval(successes: int, trials: int, z: float = 1.959963984540054) -> dict[str, Any] | None:
    if trials < 1:
        return None
    rate = successes / trials
    z2 = z * z
    denom = 1.0 + z2 / trials
    center = (rate + z2 / (2.0 * trials)) / denom
    half = z * math.sqrt((rate * (1.0 - rate) + z2 / (4.0 * trials)) / trials) / denom
    return {
        "lower": 0.0 if successes == 0 else max(0.0, center - half),
        "upper": 1.0 if successes == trials else min(1.0, center + half),
        "level": 0.95,
        "method": "wilson_score",
    }


def build_calibration_profile_for_horizon(
    rows: list[dict[str, Any]],
    horizon_hours: int,
    evaluation_cutoff: str,
    model_release: str,
    min_windows: int,
    min_events: int,
    lineage: dict[str, Any],
    empty_reason: str,
) -> dict[str, Any]:
    sorted_rows = sorted(rows, key=lambda r: r["window_start"])
    event_keys = {
        f"{ref['record_id']}@{ref['revision']}"
        for r in sorted_rows
        for ref in r.get("outcome_refs", [])
    }
    n = len(sorted_rows)
    ev_n = len(event_keys)
    gate = {
        "minimum_windows": min_windows,
        "minimum_events": min_events,
        "evaluated_windows": n,
        "evaluated_events": ev_n,
        "windows_passed": n >= min_windows,
        "events_passed": ev_n >= min_events,
        "passed": n >= min_windows and ev_n >= min_events,
    }

    # Distribution histogram (20 bins)
    bin_count = 20
    width = 1.0 / bin_count
    bins = [
        {
            "lower": i * width,
            "upper": (i + 1) * width,
            "windows": 0,
            "positive_windows": 0,
            "negative_windows": 0,
            "density": 0.0,
            "historical_reset_rate": None,
        }
        for i in range(bin_count)
    ]
    for r in sorted_rows:
        idx = min(bin_count - 1, int(math.floor(r["probability"] / width)))
        b = bins[idx]
        b["windows"] += 1
        if r["label"] == 1:
            b["positive_windows"] += 1
        else:
            b["negative_windows"] += 1
    for b in bins:
        b["density"] = 0.0 if n == 0 else b["windows"] / (n * width)
        b["historical_reset_rate"] = None if b["windows"] == 0 else b["positive_windows"] / b["windows"]

    # Welford summary
    if n == 0:
        dist_summary = {
            "mean_probability": None,
            "standard_deviation": None,
            "observed_range": {"lower": None, "upper": None},
            "display_range": {
                "lower": None,
                "upper": None,
                "standard_deviations": 4,
                "clipped_below": 0,
                "clipped_above": 0,
            },
            "suggested_threshold": {"probability": None, "standard_deviations": 2},
        }
        curve = []
        points = []
    else:
        mean_p = 0.0
        sq_diff = 0.0
        obs_lo = math.inf
        obs_hi = -math.inf
        for i, r in enumerate(sorted_rows):
            p = r["probability"]
            diff = p - mean_p
            mean_p += diff / (i + 1)
            sq_diff += diff * (p - mean_p)
            obs_lo = min(obs_lo, p)
            obs_hi = max(obs_hi, p)
        sd_p = math.sqrt(max(0.0, sq_diff / n))
        lo_idx = math.floor(max(0.0, mean_p - 4.0 * sd_p) * 100.0 + 1e-10)
        hi_idx = math.ceil(min(1.0, mean_p + 4.0 * sd_p) * 100.0 - 1e-10)
        if hi_idx - lo_idx < 5:
            missing = 5 - (hi_idx - lo_idx)
            lo_idx = max(0, math.floor(lo_idx - missing / 2.0))
            hi_idx = min(100, math.ceil(hi_idx + missing / 2.0))
        if hi_idx - lo_idx < 5:
            if lo_idx == 0:
                hi_idx = 5
            else:
                lo_idx = 95
        disp_lo = lo_idx / 100.0
        disp_hi = hi_idx / 100.0
        sug = min(0.99, max(0.01, math.ceil((mean_p + 2.0 * sd_p) * 100.0 - 1e-10) / 100.0))
        dist_summary = {
            "mean_probability": mean_p,
            "standard_deviation": sd_p,
            "observed_range": {"lower": obs_lo, "upper": obs_hi},
            "display_range": {
                "lower": disp_lo,
                "upper": disp_hi,
                "standard_deviations": 4,
                "clipped_below": sum(1 for r in sorted_rows if r["probability"] < disp_lo),
                "clipped_above": sum(1 for r in sorted_rows if r["probability"] > disp_hi),
            },
            "suggested_threshold": {"probability": sug, "standard_deviations": 2},
        }

        probs = [r["probability"] for r in sorted_rows]
        sorted_p = sorted(probs)
        def _q(q_val: float) -> float:
            idx = (len(sorted_p) - 1) * q_val
            lo, hi = math.floor(idx), math.ceil(idx)
            return sorted_p[lo] if lo == hi else sorted_p[lo] + (sorted_p[hi] - sorted_p[lo]) * (idx - lo)
        if len(probs) < 2:
            bw = 0.05
        else:
            iqr = _q(0.75) - _q(0.25)
            rscale = min(sd_p, iqr / 1.34) if iqr > 0.0 else sd_p
            silv = 0.9 * rscale * (len(probs) ** -0.2)
            bw = max(0.01, min(0.15, silv if silv > 0.0 else 0.05))
        norm_k = math.sqrt(2.0 * math.pi) * bw

        def kde(x: float) -> float:
            s = 0.0
            for pr in probs:
                for dist in (x - pr, x + pr, x - (2.0 - pr)):
                    s += math.exp(-0.5 * (dist / bw) ** 2)
            return s / (len(probs) * norm_k)

        curve = []
        points = []
        for step_idx in range(101):
            thr = round(step_idx * 0.01, 12)
            sel = [r for r in sorted_rows if r["probability"] > thr]
            sel_pos = sum(1 for r in sel if r["label"] == 1)
            indep = []
            avail_at = -math.inf
            for r in sel:
                st = parse_iso(r["window_start"]).timestamp()
                if st < avail_at:
                    continue
                indep.append(r)
                avail_at = parse_iso(r["window_end"]).timestamp()
            indep_pos = sum(1 for r in indep if r["label"] == 1)
            hit_keys = {
                f"{ref['record_id']}@{ref['revision']}"
                for r in sel
                for ref in r.get("outcome_refs", [])
            }
            hr_rate = None if len(indep) == 0 else indep_pos / len(indep)
            wilson = wilson_interval(indep_pos, len(indep))
            ev_rec = None if ev_n == 0 else len(hit_keys) / ev_n
            curve.append({
                "threshold": thr,
                "selected_windows": len(sel),
                "selected_positive_windows": sel_pos,
                "descriptive_window_reset_rate": None if len(sel) == 0 else sel_pos / len(sel),
                "non_overlapping_windows": len(indep),
                "non_overlapping_positive_windows": indep_pos,
                "historical_reset_rate": hr_rate,
                "historical_reset_rate_interval_95": wilson,
                "scorable_events": ev_n,
                "events_hit": len(hit_keys),
                "event_recall": ev_rec,
            })
            pt_ok = len(indep) >= PROBABILITY_PROFILE_POINT_MINIMUM_WINDOWS
            points.append({
                "probability": thr,
                "density": kde(thr),
                "confidence_above": hr_rate if pt_ok else None,
                "historical_hit_rate_above": hr_rate,
                "sample_count_above": len(indep),
                "confidence_interval": wilson,
                "point_sample_gate": {
                    "minimum_windows": PROBABILITY_PROFILE_POINT_MINIMUM_WINDOWS,
                    "evaluated_windows": len(indep),
                    "passed": pt_ok,
                },
                "window_count_above": len(sel),
                "event_recall": ev_rec,
            })

    return {
        "schema_version": NOTIFICATION_CALIBRATION_SCHEMA,
        "detail_schema_version": PROBABILITY_PROFILE_SCHEMA,
        "status": "insufficient" if n == 0 else ("available" if gate["passed"] else "preliminary"),
        "reason": empty_reason if n == 0 else (None if gate["passed"] else "minimum_sample_gate_not_met"),
        "preliminary": not gate["passed"],
        "horizon_hours": horizon_hours,
        "evaluation_cutoff": evaluation_cutoff,
        "model_release": model_release,
        "sample_count": n,
        "min_sample_count": min_windows,
        "event_count": ev_n,
        "min_event_count": min_events,
        "points": points,
        "sample_gate": gate,
        "sample": {
            "positive_windows": sum(1 for r in sorted_rows if r["label"] == 1),
            "negative_windows": sum(1 for r in sorted_rows if r["label"] == 0),
            "first_window_start": sorted_rows[0]["window_start"] if n > 0 else None,
            "last_window_start": sorted_rows[-1]["window_start"] if n > 0 else None,
        },
        "exclusions": {},
        "distribution_summary": dist_summary,
        "distribution": {
            "type": "histogram",
            "bin_count": bin_count,
            "bin_width": width,
            "bins": bins,
        },
        "threshold_curve": curve,
        "lineage": {
            "source_mode": "walk_forward",
            **lineage,
            "evaluated_row_hash": hash_label(sorted_rows),
        },
        "semantics": {
            "probability": "walk-forward out-of-sample cumulative first-reset probability through the selected hourly horizon",
            "threshold_comparison": "probability strictly greater than threshold",
        },
    }


# ---------------------------------------------------------------------------
# Zero-dependency AWS SigV4 S3 client & safe .tar.gz helpers
# ---------------------------------------------------------------------------

S3_EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def s3_normalize_prefix(prefix: str | None) -> str:
    if not prefix:
        return ""
    trimmed = prefix.strip()
    if not trimmed:
        return ""
    if "\\" in trimmed or "\x00" in trimmed:
        raise ValueError(f"Invalid S3 prefix (contains backslash or NUL): {prefix!r}")
    stripped = trimmed.strip("/")
    if not stripped:
        return ""
    segments = stripped.split("/")
    for seg in segments:
        if seg in ("", ".", ".."):
            raise ValueError(f"Invalid S3 prefix (disallowed path segment {seg!r}): {prefix!r}")
    return "/".join(segments) + "/"


def s3_encode_rfc3986(value: str) -> str:
    return urllib.parse.quote(value, safe="-_.~")


def s3_canonical_uri(pathname: str) -> str:
    raw = pathname if pathname.startswith("/") else f"/{pathname}"
    parts = []
    for seg in raw.split("/"):
        if not seg:
            parts.append("")
        else:
            parts.append(s3_encode_rfc3986(urllib.parse.unquote(seg)))
    return "/".join(parts)


def s3_normalize_etag(raw: str | None) -> str | None:
    if not raw:
        return None
    val = raw.strip()
    if val.startswith("W/"):
        val = val[2:].strip()
    if len(val) >= 2 and val.startswith('"') and val.endswith('"'):
        val = val[1:-1]
    return val or None


def s3_strip_quotes(raw: str) -> str:
    val = raw.strip()
    if len(val) >= 2 and (
        (val[0] == '"' and val[-1] == '"') or (val[0] == "'" and val[-1] == "'")
    ):
        return val[1:-1]
    return val


def s3_load_credentials(credentials_file: str | None) -> tuple[str, str, str | None]:
    effective_file = (
        credentials_file.strip()
        if isinstance(credentials_file, str) and credentials_file.strip()
        else os.environ.get("S3_CREDENTIALS_FILE", "").strip()
    )
    if effective_file:
        path = Path(effective_file).expanduser().resolve()
        try:
            content = path.read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise RuntimeError(f"Failed to read S3 credentials file ({path}): {exc}") from exc
        if not content:
            raise RuntimeError(f"S3 credentials file is empty: {path}")
        if content.startswith("{"):
            try:
                parsed = json.loads(content)
            except json.JSONDecodeError as exc:
                raise RuntimeError(f"S3 credentials file is not valid JSON ({path}): {exc}") from exc
            if not isinstance(parsed, dict):
                raise RuntimeError(f"S3 credentials JSON must be an object: {path}")
            access_key = (
                parsed.get("access_key_id")
                or parsed.get("accessKeyId")
                or parsed.get("S3_ACCESS_KEY_ID")
                or parsed.get("AWS_ACCESS_KEY_ID")
                or ""
            )
            secret_key = (
                parsed.get("secret_access_key")
                or parsed.get("secretAccessKey")
                or parsed.get("S3_SECRET_ACCESS_KEY")
                or parsed.get("AWS_SECRET_ACCESS_KEY")
                or ""
            )
            session_token = (
                parsed.get("session_token")
                or parsed.get("sessionToken")
                or parsed.get("S3_SESSION_TOKEN")
                or parsed.get("AWS_SESSION_TOKEN")
                or None
            )
        else:
            kv: dict[str, str] = {}
            for raw_line in content.splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#"):
                    continue
                if line.startswith("export "):
                    line = line[7:].strip()
                if "=" not in line:
                    continue
                k, v = line.split("=", 1)
                kv[k.strip().lower()] = s3_strip_quotes(v)
            access_key = (
                kv.get("access_key_id")
                or kv.get("s3_access_key_id")
                or kv.get("aws_access_key_id")
                or ""
            )
            secret_key = (
                kv.get("secret_access_key")
                or kv.get("s3_secret_access_key")
                or kv.get("aws_secret_access_key")
                or ""
            )
            session_token = (
                kv.get("session_token")
                or kv.get("s3_session_token")
                or kv.get("aws_session_token")
                or None
            )
        access_key = str(access_key).strip()
        secret_key = str(secret_key).strip()
        session_token = str(session_token).strip() if session_token else None
        if not access_key or not secret_key:
            raise RuntimeError(
                f"S3 credentials file ({path}) is missing access_key_id or secret_access_key"
            )
        return access_key, secret_key, session_token

    access_key = os.environ.get("S3_ACCESS_KEY_ID", "").strip()
    secret_key = os.environ.get("S3_SECRET_ACCESS_KEY", "").strip()
    session_token = os.environ.get("S3_SESSION_TOKEN", "").strip() or None
    if not access_key or not secret_key:
        raise RuntimeError(
            "S3 credentials not configured: set --s3-credentials-file / S3_CREDENTIALS_FILE "
            "or S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY"
        )
    return access_key, secret_key, session_token


def s3_build_object_url(
    endpoint: str,
    bucket: str,
    key: str,
    force_path_style: bool,
) -> tuple[str, str]:
    parsed = urllib.parse.urlsplit(endpoint.strip())
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise RuntimeError(f"Invalid S3 endpoint URL: {endpoint}")
    clean_bucket = bucket.strip()
    if not clean_bucket or "/" in clean_bucket:
        raise RuntimeError(f"Invalid S3 bucket: {bucket}")
    if "\\" in key or "\x00" in key:
        raise RuntimeError(f"Invalid S3 object key: {key!r}")
    clean_key = key.lstrip("/")
    if not clean_key:
        raise RuntimeError("S3 object key must be non-empty")
    key_segments = clean_key.split("/")
    if any(seg in ("", ".", "..") for seg in key_segments):
        raise RuntimeError(f"S3 object key contains disallowed path segment: {key!r}")
    encoded_key = "/".join(s3_encode_rfc3986(seg) for seg in key_segments)
    base_path = parsed.path.rstrip("/")

    port = parsed.port
    default_port = 80 if parsed.scheme == "http" else 443
    hostname = parsed.hostname
    if not force_path_style:
        hostname = f"{clean_bucket}.{hostname}"
    host_display = f"[{hostname}]" if ":" in hostname else hostname
    netloc = host_display if (port is None or port == default_port) else f"{host_display}:{port}"

    if force_path_style:
        req_path = f"{base_path}/{s3_encode_rfc3986(clean_bucket)}/{encoded_key}"
    else:
        req_path = f"{base_path}/{encoded_key}"

    url = urllib.parse.urlunsplit((parsed.scheme, netloc, req_path, "", ""))
    return url, netloc


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def s3_request(
    *,
    method: str,
    endpoint: str,
    bucket: str,
    key: str,
    region: str,
    force_path_style: bool,
    creds: tuple[str, str, str | None],
    body: bytes | None = None,
    content_type: str | None = None,
    timeout: float = 60.0,
) -> tuple[int, dict[str, str], bytes]:
    access_key, secret_key, session_token = creds
    url, host_header = s3_build_object_url(endpoint, bucket, key, force_path_style)
    parsed = urllib.parse.urlsplit(url)
    payload = body if body is not None else b""
    payload_hash = hashlib.sha256(payload).hexdigest() if payload else S3_EMPTY_SHA256

    now_utc = datetime.now(timezone.utc)
    date_stamp = now_utc.strftime("%Y%m%d")
    amz_date = now_utc.strftime("%Y%m%dT%H%M%SZ")
    effective_region = region.strip() or "auto"

    signed_map: dict[str, str] = {
        "host": host_header,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if session_token:
        signed_map["x-amz-security-token"] = session_token
    if content_type:
        signed_map["content-type"] = content_type

    sorted_keys = sorted(signed_map.keys())
    canonical_headers = "".join(f"{k}:{signed_map[k].strip()}\n" for k in sorted_keys)
    signed_headers = ";".join(sorted_keys)
    canonical_uri = s3_canonical_uri(parsed.path)
    query_pairs = sorted(
        (s3_encode_rfc3986(k), s3_encode_rfc3986(v))
        for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    )
    canonical_query = "&".join(f"{k}={v}" for k, v in query_pairs)

    canonical_request = "\n".join([
        method.upper(),
        canonical_uri,
        canonical_query,
        canonical_headers,
        signed_headers,
        payload_hash,
    ])
    credential_scope = f"{date_stamp}/{effective_region}/s3/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        credential_scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    k_date = _hmac_sha256(f"AWS4{secret_key}".encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, effective_region)
    k_service = _hmac_sha256(k_region, "s3")
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    req_headers = {k: v for k, v in signed_map.items() if k != "host"}
    req_headers["Authorization"] = auth_header

    req = urllib.request.Request(
        url,
        data=payload if method.upper() == "PUT" else None,
        headers=req_headers,
        method=method.upper(),
    )
    is_loopback = parsed.hostname in ("127.0.0.1", "localhost", "::1")
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if is_loopback
        else urllib.request.build_opener()
    )
    try:
        with opener.open(req, timeout=timeout) as resp:
            status = int(resp.status)
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            data = resp.read()
    except urllib.error.HTTPError as exc:
        err_snippet = ""
        try:
            err_snippet = exc.read().decode("utf-8", errors="replace")[:200].strip()
        except Exception:
            pass
        detail = f": {err_snippet}" if err_snippet else ""
        raise RuntimeError(f"S3 {method.upper()} {key} failed with HTTP {exc.code}{detail}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"S3 {method.upper()} {key} network error: {exc.reason}") from exc

    expected_len = resp_headers.get("content-length")
    if expected_len is not None and expected_len.strip().isdigit():
        if len(data) != int(expected_len.strip()):
            raise RuntimeError(
                f"S3 {method.upper()} {key} truncated transfer: got {len(data)} of {expected_len} bytes"
            )
    return status, resp_headers, data


def s3_extract_tar_gz_safe(archive_bytes: bytes, dest_dir: Path) -> int:
    dest_dir.mkdir(parents=True, exist_ok=True)
    abs_dest = dest_dir.resolve()
    extracted = 0
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as tf:
        for member in tf.getmembers():
            raw_name = member.name
            if not raw_name or "\x00" in raw_name or "\\" in raw_name:
                raise RuntimeError(f"Tar archive contains unsafe member path: {raw_name!r}")
            if raw_name.startswith("/") or (len(raw_name) >= 2 and raw_name[1] == ":"):
                raise RuntimeError(f"Tar archive contains disallowed absolute path: {raw_name!r}")
            cleaned = raw_name
            while cleaned.startswith("./"):
                cleaned = cleaned[2:]
            cleaned = cleaned.rstrip("/")
            if cleaned in ("", "."):
                if member.isdir():
                    continue
                raise RuntimeError(f"Tar archive contains invalid file path: {raw_name!r}")
            parts = [p for p in cleaned.split("/") if p not in ("", ".")]
            if any(p == ".." for p in parts):
                raise RuntimeError(f"Tar archive contains disallowed path traversal: {raw_name!r}")
            if not (member.isfile() or member.isdir()):
                raise RuntimeError(f"Tar archive contains disallowed non-regular entry: {raw_name!r}")
            target = (abs_dest / Path(*parts)).resolve()
            if target != abs_dest and abs_dest not in target.parents:
                raise RuntimeError(f"Tar archive entry escapes target directory: {raw_name!r}")
            if member.isdir():
                target.mkdir(parents=True, exist_ok=True)
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                src = tf.extractfile(member)
                if src is None:
                    raise RuntimeError(f"Failed to read file member from archive: {raw_name!r}")
                with src:
                    target.write_bytes(src.read())
                extracted += 1
    return extracted


def s3_pack_dir_to_tar_gz(source_dir: Path) -> bytes:
    buf = io.BytesIO()
    abs_source = source_dir.resolve()
    with tarfile.open(fileobj=buf, mode="w:gz", format=tarfile.PAX_FORMAT) as tf:
        for item in sorted(abs_source.rglob("*"), key=lambda p: p.relative_to(abs_source).as_posix()):
            name = item.name
            if name.startswith(".tmp") or ".tmp." in name or name.endswith(".tmp"):
                continue
            if item.is_symlink():
                continue
            rel = item.relative_to(abs_source).as_posix()
            if item.is_dir():
                info = tarfile.TarInfo(name=rel)
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                info.mtime = int(item.stat().st_mtime)
                tf.addfile(info)
            elif item.is_file():
                data = item.read_bytes()
                info = tarfile.TarInfo(name=rel)
                info.type = tarfile.REGTYPE
                info.size = len(data)
                info.mode = 0o644
                info.mtime = int(item.stat().st_mtime)
                tf.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compute-agnostic offline trainer for codex-reset-forecaster (training-bundle/1 -> model-bundle/1)",
    )
    parser.add_argument("--dataset", default=None, help="Path to exported training-bundle/1 directory")
    parser.add_argument("--output", default=None, help="Path to output model-bundle/1 directory")
    parser.add_argument("--arch", choices=["linear", "mlp"], default="linear", help="Model architecture")
    parser.add_argument("--backend", choices=["auto", "torch", "jax", "numpy", "stdlib"], default="auto")
    parser.add_argument("--hidden-dims", default="32,16", help="Comma-separated MLP hidden layer widths")
    parser.add_argument("--activation", choices=["relu", "gelu", "tanh", "silu"], default="gelu")
    parser.add_argument("--epochs", type=int, default=250, help="Training epochs for MLP")
    parser.add_argument("--lr", type=float, default=0.01, help="Learning rate for MLP")
    parser.add_argument("--weight-decay", type=float, default=0.01, help="L2 weight decay for MLP")
    parser.add_argument("--ensemble", type=int, default=3, help="Number of MLP ensemble members (1 = single MLP)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument(
        "--s3",
        action="store_true",
        help="Pull datasets/latest.tar.gz from S3, train, and push models/latest.tar.gz back to S3",
    )
    parser.add_argument("--s3-pull", action="store_true", help="Pull datasets/latest.tar.gz from S3")
    parser.add_argument("--s3-push", action="store_true", help="Push trained model-bundle/1 to S3 models/latest.tar.gz")
    parser.add_argument("--s3-credentials-file", default=None, help="Path to S3 credentials file (JSON or KEY=VALUE)")
    parser.add_argument("--s3-endpoint", default=None, help="S3 endpoint URL (defaults to S3_ENDPOINT)")
    parser.add_argument("--s3-bucket", default=None, help="S3 bucket name (defaults to S3_BUCKET)")
    parser.add_argument("--s3-region", default=None, help="S3 region (defaults to S3_REGION or 'auto')")
    parser.add_argument("--s3-prefix", default=None, help="Optional S3 key prefix (defaults to S3_PREFIX)")
    parser.add_argument(
        "--s3-force-path-style",
        choices=["true", "false"],
        default=None,
        help="Use path-style S3 URLs (defaults to S3_FORCE_PATH_STYLE or 'true')",
    )
    args = parser.parse_args()

    s3_pull = bool(args.s3 or args.s3_pull)
    s3_push = bool(args.s3 or args.s3_push)
    if not s3_pull and not args.dataset:
        parser.error("--dataset is required unless --s3 or --s3-pull is set")
    if not s3_push and not args.output:
        parser.error("--output is required unless --s3 or --s3-push is set")

    s3_settings: dict[str, Any] | None = None
    if s3_pull or s3_push:
        endpoint = (args.s3_endpoint or os.environ.get("S3_ENDPOINT", "")).strip()
        bucket = (args.s3_bucket or os.environ.get("S3_BUCKET", "")).strip()
        region = (args.s3_region or os.environ.get("S3_REGION", "auto")).strip() or "auto"
        prefix = s3_normalize_prefix(
            args.s3_prefix if args.s3_prefix is not None else os.environ.get("S3_PREFIX", "")
        )
        raw_path_style = (
            args.s3_force_path_style
            if args.s3_force_path_style is not None
            else os.environ.get("S3_FORCE_PATH_STYLE", "true")
        )
        force_path_style = raw_path_style.strip().lower() != "false"
        timeout_ms_raw = os.environ.get("S3_REQUEST_TIMEOUT_MS", "60000").strip()
        timeout_sec = max(1.0, int(timeout_ms_raw) / 1000.0) if timeout_ms_raw.isdigit() else 60.0
        if not endpoint or not bucket:
            raise SystemExit("S3 mode requires S3_ENDPOINT (--s3-endpoint) and S3_BUCKET (--s3-bucket)")
        creds = s3_load_credentials(args.s3_credentials_file)
        s3_settings = {
            "endpoint": endpoint,
            "bucket": bucket,
            "region": region,
            "prefix": prefix,
            "force_path_style": force_path_style,
            "timeout": timeout_sec,
            "creds": creds,
        }

    temp_dirs: list[Path] = []
    s3_pull_meta: dict[str, Any] | None = None
    s3_push_meta: dict[str, Any] | None = None

    try:
        if s3_pull:
            assert s3_settings is not None
            if args.dataset:
                dataset_dir = Path(args.dataset)
            else:
                tmp_ds = Path(tempfile.mkdtemp(prefix="reset-train-s3-dataset-"))
                temp_dirs.append(tmp_ds)
                dataset_dir = tmp_ds
            dataset_key = f"{s3_settings['prefix']}datasets/latest.tar.gz"
            _, headers, archive_bytes = s3_request(
                method="GET",
                endpoint=s3_settings["endpoint"],
                bucket=s3_settings["bucket"],
                key=dataset_key,
                region=s3_settings["region"],
                force_path_style=s3_settings["force_path_style"],
                creds=s3_settings["creds"],
                timeout=s3_settings["timeout"],
            )
            extracted_files = s3_extract_tar_gz_safe(archive_bytes, dataset_dir)
            s3_pull_meta = {
                "key": dataset_key,
                "etag": s3_normalize_etag(headers.get("etag")),
                "size": len(archive_bytes),
                "extracted_files": extracted_files,
            }
        else:
            dataset_dir = Path(args.dataset)

        if args.output:
            output_dir = Path(args.output)
        else:
            tmp_out = Path(tempfile.mkdtemp(prefix="reset-train-s3-model-"))
            temp_dirs.append(tmp_out)
            output_dir = tmp_out

        return _run_training(
            args=args,
            dataset_dir=dataset_dir,
            output_dir=output_dir,
            s3_push=s3_push,
            s3_settings=s3_settings,
            s3_pull_meta=s3_pull_meta,
        )
    finally:
        for tmp in temp_dirs:
            shutil.rmtree(tmp, ignore_errors=True)


def _run_training(
    *,
    args: argparse.Namespace,
    dataset_dir: Path,
    output_dir: Path,
    s3_push: bool,
    s3_settings: dict[str, Any] | None,
    s3_pull_meta: dict[str, Any] | None,
) -> int:
    manifest = json.loads((dataset_dir / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("schema_version") != "training-bundle/1":
        raise SystemExit(f"Unsupported dataset schema_version: {manifest.get('schema_version')}")

    train_doc = json.loads((dataset_dir / manifest["files"]["train_dataset"]).read_text(encoding="utf-8"))
    wf_doc = json.loads((dataset_dir / manifest["files"]["walk_forward_folds"]).read_text(encoding="utf-8"))

    backend_name, backend_mod = detect_backend(args.backend)
    feature_names = manifest["feature_names"]
    hyperparams = manifest["model_hyperparameters"]
    priors_dict = manifest.get("priors", {}).get("coefficient_priors", {})
    support_policy = manifest["feature_support_policy"]
    hidden_dims = [int(x.strip()) for x in args.hidden_dims.split(",") if x.strip()]

    full_neg = [entry["row"] for entry in train_doc.get("negative_examples", [])]
    full_ev = [(entry["rows"], entry["exposures"]) for entry in train_doc.get("event_intervals", [])]
    min_outcomes = int(hyperparams.get("minimum_outcomes", 3))
    if len(full_ev) < min_outcomes:
        raise SystemExit(f"Training bundle has {len(full_ev)} confirmed outcomes; need at least {min_outcomes}")

    def fit_one(neg_r: list[list[float]], ev_r: list[tuple[list[list[float]], list[float]]], seed_offset: int = 0) -> dict[str, Any]:
        if args.arch == "linear":
            return train_ridge_model(
                neg_r, ev_r, feature_names, hyperparams, priors_dict, support_policy,
                backend_name, backend_mod,
            )
        return train_mlp_model(
            neg_r, ev_r, feature_names, hyperparams, support_policy,
            hidden_dims, args.activation, args.epochs, args.lr, args.weight_decay,
            args.ensemble, args.seed + seed_offset, backend_name, backend_mod,
        )

    fitted_full = fit_one(full_neg, full_ev, 0)
    if not fitted_full["converged"]:
        raise SystemExit(f"Full model optimization did not converge ({fitted_full['stop_reason']})")

    # Walk-forward evaluation & 28-horizon calibration rows
    row_pool = wf_doc.get("row_pool", [])
    wf_policy = manifest["walk_forward_policy"]
    top_count = int(wf_policy["top_window_hours_per_week"])
    cal_horizons = [int(h) for h in manifest.get("calibration_horizons", [1, 2, 3, 4])]
    rows_by_horizon: dict[int, list[dict[str, Any]]] = {h: [] for h in cal_horizons}

    evaluated_folds = []
    rejected_folds = list(wf_doc.get("rejected_folds", []))
    fold_dispositions = [
        dict(d) for d in wf_doc.get("fold_dispositions", []) if d.get("status") == "rejected"
    ]
    all_rows = []
    all_alerts = []
    event_results = []

    for f_idx, fold in enumerate(wf_doc.get("folds", [])):
        f_neg = [row_pool[idx] for idx in fold["train"]["negative_row_indices"]]
        f_ev = [
            ([row_pool[idx] for idx in entry["row_indices"]], entry["exposures"])
            for entry in fold["train"]["event_intervals"]
        ]
        try:
            fold_model = fit_one(f_neg, f_ev, (f_idx + 1) * 1009)
        except Exception as exc:
            rej = {
                "origin": fold["origin"],
                "end": fold["end"],
                "reason": "challenger_training_failed",
                "diagnostic_hash": hash_label({"reason": "challenger_training_failed", "error": str(exc)}),
            }
            rejected_folds.append(rej)
            fold_dispositions.append({
                "origin": fold["origin"],
                "end": fold["end"],
                "status": "rejected",
                "reason": rej["reason"],
                "diagnostic_hash": rej["diagnostic_hash"],
            })
            continue
        if not fold_model["converged"]:
            rej = {
                "origin": fold["origin"],
                "end": fold["end"],
                "reason": "challenger_nonconverged",
                "diagnostic_hash": hash_label({"reason": "challenger_nonconverged"}),
            }
            rejected_folds.append(rej)
            fold_dispositions.append({
                "origin": fold["origin"],
                "end": fold["end"],
                "status": "rejected",
                "reason": rej["reason"],
                "diagnostic_hash": rej["diagnostic_hash"],
            })
            continue

        fold_rows = []
        for anchor_entry in fold.get("anchors", []):
            anchor_dt = parse_iso(anchor_entry["anchor"])
            slot_indices = anchor_entry["slot_row_indices"]
            refrac = anchor_entry.get("refractory_multipliers")
            hazard_entries = []
            for offset, pool_idx in enumerate(slot_indices):
                st = anchor_dt + timedelta(hours=offset)
                raw_h = predict_fitted_hazard(fold_model, row_pool[pool_idx])
                mult = refrac[offset] if isinstance(refrac, list) else 1.0
                hazard_entries.append({
                    "start": format_iso(st),
                    "end": format_iso(st + timedelta(hours=1)),
                    "hazard": clamp(raw_h, 0.0, 1.0) * mult,
                })

            auth = anchor_entry.get("authority_timing")
            if auth and auth.get("asserted_time_range") and auth.get("prior_reliability") is not None:
                alloc_entries = hazard_entries
                alloc_indices = auth.get("allocation_row_indices")
                alloc_start = auth.get("allocation_start_offset")
                if alloc_indices and alloc_start is not None:
                    alloc_ref = auth.get("allocation_refractory_multipliers")
                    alloc_entries = []
                    for i_a, pool_idx in enumerate(alloc_indices):
                        st = anchor_dt + timedelta(hours=int(alloc_start) + i_a)
                        raw_h = predict_fitted_hazard(fold_model, row_pool[pool_idx])
                        mult = alloc_ref[i_a] if isinstance(alloc_ref, list) else 1.0
                        alloc_entries.append({
                            "start": format_iso(st),
                            "end": format_iso(st + timedelta(hours=1)),
                            "hazard": clamp(raw_h, 0.0, 1.0) * mult,
                        })
                hazard_entries = apply_authority_timing_mixture(
                    hazard_entries,
                    alloc_entries,
                    auth["asserted_time_range"],
                    float(auth["prior_reliability"]),
                    float(auth.get("baseline_power", 0.5)),
                )

            surv = 1.0
            cumulative = []
            for e in hazard_entries:
                surv *= 1.0 - clamp(e["hazard"], 0.0, 1.0)
                cumulative.append(clamp(1.0 - surv, 0.0, 1.0))

            if anchor_entry.get("label_4h") is not None and len(cumulative) >= 4:
                fold_rows.append({
                    "fold_origin": fold["origin"],
                    "anchor": anchor_entry["anchor"],
                    "window_end": anchor_entry["window_end_4h"],
                    "probability": cumulative[3],
                    "baseline_probability": float(fold["baseline_4h"]),
                    "label": int(anchor_entry["label_4h"]),
                })

            cal_labels = anchor_entry.get("calibration_labels", {})
            for h in cal_horizons:
                cl = cal_labels.get(str(h))
                if not cl or len(cumulative) < h:
                    continue
                rows_by_horizon[h].append({
                    "window_start": anchor_entry["anchor"],
                    "window_end": format_iso(anchor_dt + timedelta(hours=h)),
                    "probability": cumulative[h - 1],
                    "label": int(cl["label"]),
                    "outcome_refs": cl.get("outcome_refs", []),
                })

        if len(fold_rows) < top_count:
            rej = {
                "origin": fold["origin"],
                "end": fold["end"],
                "reason": "insufficient_scorable_anchors_for_fixed_alert_budget",
                "diagnostic_hash": hash_label({"reason": "insufficient_scorable_anchors_for_fixed_alert_budget"}),
            }
            rejected_folds.append(rej)
            fold_dispositions.append({
                "origin": fold["origin"],
                "end": fold["end"],
                "status": "rejected",
                "reason": rej["reason"],
                "diagnostic_hash": rej["diagnostic_hash"],
            })
            continue

        ranked = sorted(fold_rows, key=lambda r: (-r["probability"], r["anchor"]))
        alerts = ranked[:min(top_count, len(ranked))]

        for ev in fold.get("events", []):
            ev_start = parse_iso(ev["occurred_time_range"]["start"]).timestamp()
            ev_end = parse_iso(ev["occurred_time_range"]["end"]).timestamp()
            elig = [
                r for r in fold_rows
                if parse_iso(r["anchor"]).timestamp() < ev_start
                and parse_iso(r["anchor"]).timestamp() < ev_end
                and parse_iso(r["window_end"]).timestamp() > ev_start
            ]
            if not elig:
                continue
            matching = [
                a for a in alerts
                if parse_iso(a["anchor"]).timestamp() < ev_start
                and parse_iso(a["anchor"]).timestamp() < ev_end
                and parse_iso(a["window_end"]).timestamp() > ev_start
            ]
            highest_prior = sorted(elig, key=lambda r: (-r["probability"], r["anchor"]))[0]
            prior_alerts = [a for a in alerts if parse_iso(a["anchor"]).timestamp() < ev_start]
            policy_peak = sorted(prior_alerts, key=lambda r: (-r["probability"], r["anchor"]))[0] if prior_alerts else None
            rank_idx = next((i + 1 for i, r in enumerate(ranked) if r["anchor"] == highest_prior["anchor"]), None)
            lead_hours = None if not matching else max(
                (ev_start - parse_iso(a["anchor"]).timestamp()) / 3600.0 for a in matching
            )
            event_results.append({
                "outcome_ref": ev["outcome_ref"],
                "occurred_time_range": ev["occurred_time_range"],
                "fold_origin": fold["origin"],
                "hit": len(matching) > 0,
                "settlement": "hit" if matching else "miss",
                "useful_lead_hours": lead_hours,
                "maximum_prior_probability": highest_prior["probability"],
                "highest_prior_rank": rank_idx,
                "alert_rank_cutoff": min(top_count, len(ranked)),
                "forecast_issued_at": highest_prior["anchor"],
                "ranked_window": {
                    "start": highest_prior["anchor"],
                    "end": highest_prior["window_end"],
                    "probability": highest_prior["probability"],
                },
                "policy_peak_window": (
                    {
                        "start": policy_peak["anchor"],
                        "end": policy_peak["window_end"],
                        "probability": policy_peak["probability"],
                    }
                    if policy_peak
                    else None
                ),
                "model_version": f"walk-forward/{args.arch}",
            })

        fold_n = len(fold_rows)
        fold_brier = None if fold_n == 0 else sum((r["probability"] - r["label"]) ** 2 for r in fold_rows) / fold_n
        fold_cal = []
        for i in range(10):
            lo, hi = i / 10.0, (i + 1) / 10.0
            sub = [r for r in fold_rows if min(9, int(math.floor(r["probability"] * 10.0))) == i]
            fold_cal.append({
                "lower": lo,
                "upper": hi,
                "count": len(sub),
                "mean_prediction": None if not sub else sum(r["probability"] for r in sub) / len(sub),
                "observed_rate": None if not sub else sum(r["label"] for r in sub) / len(sub),
            })
        fold_ece = None if fold_n == 0 else sum(
            0.0 if b["count"] == 0 else (b["count"] / fold_n) * abs(b["mean_prediction"] - b["observed_rate"])
            for b in fold_cal
        )
        fold_label_fingerprint = hash_label([
            {
                "anchor": r["anchor"],
                "window_end": r["window_end"],
                "label": r["label"],
            }
            for r in sorted(fold_rows, key=lambda item: item["anchor"])
        ])
        ev_fold = {
            "origin": fold["origin"],
            "end": fold["end"],
            "label_fingerprint": fold_label_fingerprint,
            "training_event_count": fold["training_event_count"],
            "training_exposure_hours": fold["training_exposure_hours"],
            "evaluated_windows": fold_n,
            "event_count": len(fold.get("events", [])),
            "top_window_count": top_count,
            "selected_alert_count": len(alerts),
            "required_anchor_count": fold["required_anchor_count"],
            "covered_anchor_count": fold["covered_anchor_count"],
            "coverage_fraction": fold["coverage_fraction"],
            "brier_score": fold_brier,
            "expected_calibration_error": fold_ece,
            "calibration": fold_cal,
            "evaluated_window_hash": hash_label(fold_rows),
        }
        evaluated_folds.append(ev_fold)
        fold_dispositions.append({
            "origin": fold["origin"],
            "end": fold["end"],
            "status": "accepted",
            "evaluated_window_hash": ev_fold["evaluated_window_hash"],
        })
        all_rows.extend(fold_rows)
        all_alerts.extend(alerts)

    fold_dispositions.sort(key=lambda d: d["origin"])
    n_rows = len(all_rows)
    n_events = len(event_results)
    brier = None if n_rows == 0 else sum((r["probability"] - r["label"]) ** 2 for r in all_rows) / n_rows
    base_brier = None if n_rows == 0 else sum((r["baseline_probability"] - r["label"]) ** 2 for r in all_rows) / n_rows
    brier_skill = None if (brier is None or base_brier is None or base_brier == 0.0) else 1.0 - brier / base_brier
    log_loss = None if n_rows == 0 else sum(
        -(r["label"] * math.log(clamp(r["probability"], 1e-12, 1.0 - 1e-12))
          + (1 - r["label"]) * math.log(1.0 - clamp(r["probability"], 1e-12, 1.0 - 1e-12)))
        for r in all_rows
    ) / n_rows

    cal_buckets = []
    for i in range(10):
        lo, hi = i / 10.0, (i + 1) / 10.0
        sub = [r for r in all_rows if min(9, int(math.floor(r["probability"] * 10.0))) == i]
        cal_buckets.append({
            "lower": lo,
            "upper": hi,
            "count": len(sub),
            "mean_prediction": None if not sub else sum(r["probability"] for r in sub) / len(sub),
            "observed_rate": None if not sub else sum(r["label"] for r in sub) / len(sub),
        })
    ece = None if n_rows == 0 else sum(
        0.0 if b["count"] == 0 else (b["count"] / n_rows) * abs(b["mean_prediction"] - b["observed_rate"])
        for b in cal_buckets
    )
    ev_recall = None if n_events == 0 else sum(1 for e in event_results if e["hit"]) / n_events
    false_alerts = sum(1 for a in all_alerts if a["label"] == 0)
    leads = sorted(e["useful_lead_hours"] for e in event_results if e["useful_lead_hours"] is not None)
    med_lead = None if not leads else (leads[len(leads) // 2] if len(leads) % 2 == 1 else 0.5 * (leads[len(leads) // 2 - 1] + leads[len(leads) // 2]))

    min_win = int(wf_policy["minimum_live_evaluation_windows"])
    min_ev = int(wf_policy["minimum_live_evaluation_events"])
    gate = {
        "minimum_event_window_recall": float(wf_policy["minimum_event_window_recall"]),
        "require_brier_skill_above": float(wf_policy["require_brier_skill_above"]),
        "maximum_expected_calibration_error": float(wf_policy["maximum_expected_calibration_error"]),
        "event_window_recall_passed": ev_recall is not None and ev_recall >= float(wf_policy["minimum_event_window_recall"]),
        "brier_skill_passed": brier_skill is not None and brier_skill > float(wf_policy["require_brier_skill_above"]),
        "calibration_passed": ece is not None and ece <= float(wf_policy["maximum_expected_calibration_error"]),
        "coverage_passed": len(evaluated_folds) > 0 and all(f.get("reason") != "incomplete_fold_coverage" for f in rejected_folds) and all(f["coverage_fraction"] == 1 for f in evaluated_folds),
        "fold_disposition_passed": len(evaluated_folds) > 0 and all(d["status"] != "rejected" for d in fold_dispositions),
        "minimum_live_evaluation_windows": min_win,
        "minimum_live_evaluation_events": min_ev,
        "evaluated_windows_passed": n_rows >= min_win,
        "evaluated_events_passed": n_events >= min_ev,
        "sample_threshold_passed": n_rows >= min_win and n_events >= min_ev,
    }
    gate["passed"] = (
        gate["event_window_recall_passed"]
        and gate["brier_skill_passed"]
        and gate["calibration_passed"]
        and gate["coverage_passed"]
        and gate["fold_disposition_passed"]
        and gate["sample_threshold_passed"]
    )
    validation_status = "validated" if gate["passed"] else "provisional"

    trained_at = format_iso(datetime.now(timezone.utc))
    effective_backend = fitted_full["backend_name"]
    training_data_hash = sha256_hex({
        "training_cutoff": manifest["knowledge_cutoff"],
        "negative_rows": full_neg,
        "event_intervals": [
            {"rows": rows, "exposures": exps}
            for rows, exps in full_ev
        ],
    })
    fit_sig_hash = sha256_hex({
        "architecture": fitted_full["architecture"],
        "feature_transform": fitted_full["feature_transform"],
        "parameters": fitted_full["parameters"],
    })
    policy_hash = sha256_hex({
        "artifact_version": MODEL_ARTIFACT_VERSION,
        "fit_artifact_hash": fit_sig_hash,
        "model_contract_hash": manifest["model_contract_hash"],
        "training_algorithm_signature": manifest.get("training_algorithm_signature", manifest["model_contract_hash"]),
    })
    model_version = f"{MODEL_VERSION_PREFIX}-{policy_hash[:12]}"
    calibrator = manifest["model_hyperparameters"].get("calibrator", {
        "version": "identity-hourly-hazard/1",
        "method": "identity",
        "fit_source": "none",
    })

    portable_model: dict[str, Any] = {
        "schema_version": PORTABLE_MODEL_SCHEMA,
        "architecture": fitted_full["architecture"],
        "family": fitted_full["family"],
        "artifact_version": MODEL_ARTIFACT_VERSION,
        "model_version": model_version,
        "compute_backend": effective_backend,
        "validation_status": validation_status,
        "trained_at": trained_at,
        "training_cutoff": manifest["knowledge_cutoff"],
        "feature_schema_version": manifest["feature_schema_version"],
        "feature_names": feature_names,
        "model_contract_hash": manifest["model_contract_hash"],
        "evaluation_contract_hash": manifest["evaluation_contract_hash"],
        "config_hash": manifest["config_hash"],
        "training_data_hash": training_data_hash,
        "converged": bool(fitted_full["converged"]),
        "stop_reason": fitted_full["stop_reason"],
        "iterations": int(fitted_full["iterations"]),
        "objective": fitted_full["objective"],
        "gradient_norm": fitted_full["gradient_norm"],
        "event_count": int(fitted_full["event_count"]),
        "example_count": int(fitted_full["example_count"]),
        "lambda": fitted_full["lambda"],
        "feature_transform": fitted_full["feature_transform"],
        "parameters": fitted_full["parameters"],
        "feature_support": fitted_full["feature_support"],
        "calibrator_version": calibrator.get("version", "identity-hourly-hazard/1"),
        "calibrator": calibrator,
        "uncertainty": fitted_full["uncertainty"],
        "training_outcome_snapshot_refs": manifest.get("lineage", {}).get("training_outcome_snapshot_refs", []),
        "training_outcome_snapshot_hash": manifest.get("lineage", {}).get("training_outcome_snapshot_hash"),
        "training_coverage_assertion_refs": manifest.get("lineage", {}).get("training_coverage_assertion_refs", []),
        "training_coverage_assertion_snapshot_hash": manifest.get("lineage", {}).get("training_coverage_assertion_snapshot_hash"),
    }
    artifact_hash = sha256_hex(portable_model)
    portable_model["artifact_hash"] = artifact_hash

    evaluation_summary = {
        "schema_version": EVALUATION_SUMMARY_SCHEMA,
        "evaluation_version": "reset-evaluation/0.4.0",
        "mode": "walk_forward",
        "evidence_mode": manifest["evidence_mode"],
        "generated_at": trained_at,
        "evaluation_cutoff": manifest["evaluation_cutoff"],
        "compute_backend": effective_backend,
        "validation_status": validation_status,
        "outcome_coverage_providers": manifest["outcome_coverage_providers"],
        "model": {
            "model_version": model_version,
            "artifact_hash": artifact_hash,
            "architecture": fitted_full["architecture"],
            "compute_backend": effective_backend,
            "feature_schema_version": manifest["feature_schema_version"],
            "model_contract_hash": manifest["model_contract_hash"],
            "training_cutoff": manifest["knowledge_cutoff"],
        },
        "alert_policy": {
            "type": "fixed_top_n_per_fold",
            "budget": top_count,
            "tie_breaker": "earlier_anchor",
        },
        "folds": evaluated_folds,
        "rejected_folds": rejected_folds,
        "fold_dispositions": fold_dispositions,
        "provenance": {
            "config_hash": manifest["config_hash"],
            "model_contract_hash": manifest["model_contract_hash"],
            "evaluation_contract_hash": manifest["evaluation_contract_hash"],
            "feature_schema_version": manifest["feature_schema_version"],
            "fold_signature": hash_label(evaluated_folds),
            "fold_disposition_hash": hash_label(fold_dispositions),
            "evaluation_sample_hash": hash_label(all_rows),
            "outcome_refs": manifest.get("lineage", {}).get(
                "evaluation_outcome_refs",
                manifest.get("lineage", {}).get("training_outcome_snapshot_refs", []),
            ),
            "coverage_assertion_refs": manifest.get("lineage", {}).get(
                "evaluation_coverage_assertion_refs",
                manifest.get("lineage", {}).get("training_coverage_assertion_refs", []),
            ),
        },
        "metrics": {
            "evaluated_windows": n_rows,
            "evaluated_events": n_events,
            "event_window_recall": ev_recall,
            "brier_score": brier,
            "baseline_brier_score": base_brier,
            "brier_skill": brier_skill,
            "expected_calibration_error": ece,
            "calibration_intercept": None,
            "calibration_slope": None,
            "average_precision": None,
            "log_loss": log_loss,
            "false_high_probability_alerts": false_alerts,
            "false_high_probability_alerts_by_month": {},
            "false_alerts_top_n_policy": false_alerts,
            "false_probability_ge_0_5_windows": sum(1 for r in all_rows if r["probability"] >= 0.5 and r["label"] == 0),
            "median_useful_lead_hours": med_lead,
            "median_policy_peak_absolute_error_hours": None,
        },
        "calibration": cal_buckets,
        "events": event_results,
        "gate": gate,
    }

    horizons_map = {}
    cal_lineage = {
        "training_cutoff": manifest["knowledge_cutoff"],
        "model_contract_hash": manifest["model_contract_hash"],
        "fold_signature": hash_label(evaluated_folds),
    }
    empty_reason = "walk_forward_folds_unavailable" if len(evaluated_folds) == 0 else "no_mature_covered_windows"
    for h in sorted(cal_horizons):
        horizons_map[str(h)] = build_calibration_profile_for_horizon(
            rows_by_horizon[h],
            h,
            manifest["evaluation_cutoff"],
            MODEL_VERSION_PREFIX,
            min_win,
            min_ev,
            cal_lineage,
            empty_reason,
        )

    calibration_profiles = {
        "schema_version": CALIBRATION_PROFILES_SCHEMA,
        "generated_at": trained_at,
        "evaluation_cutoff": manifest["evaluation_cutoff"],
        "model_version": model_version,
        "artifact_hash": artifact_hash,
        "model_release": MODEL_VERSION_PREFIX,
        "compute_backend": effective_backend,
        "source_mode": "walk_forward",
        "horizons": horizons_map,
    }

    bundle_manifest = {
        "schema_version": MODEL_BUNDLE_SCHEMA,
        "created_at": trained_at,
        "model_version": model_version,
        "artifact_hash": artifact_hash,
        "architecture": fitted_full["architecture"],
        "compute_backend": effective_backend,
        "validation_status": validation_status,
        "training_cutoff": manifest["knowledge_cutoff"],
        "feature_schema_version": manifest["feature_schema_version"],
        "model_contract_hash": manifest["model_contract_hash"],
        "files": {
            "model": "model.json",
            "evaluation_summary": "evaluation-summary.json",
            "calibration_profiles": "calibration-profiles.json",
        },
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    write_json_atomic(output_dir / "manifest.json", bundle_manifest)
    write_json_atomic(output_dir / "model.json", portable_model)
    write_json_atomic(output_dir / "evaluation-summary.json", evaluation_summary)
    write_json_atomic(output_dir / "calibration-profiles.json", calibration_profiles)

    s3_push_meta: dict[str, Any] | None = None
    if s3_push:
        assert s3_settings is not None
        model_key = f"{s3_settings['prefix']}models/latest.tar.gz"
        archive_bytes = s3_pack_dir_to_tar_gz(output_dir)
        _, push_headers, _ = s3_request(
            method="PUT",
            endpoint=s3_settings["endpoint"],
            bucket=s3_settings["bucket"],
            key=model_key,
            region=s3_settings["region"],
            force_path_style=s3_settings["force_path_style"],
            creds=s3_settings["creds"],
            body=archive_bytes,
            content_type="application/gzip",
            timeout=s3_settings["timeout"],
        )
        s3_push_meta = {
            "key": model_key,
            "etag": s3_normalize_etag(push_headers.get("etag")),
            "size": len(archive_bytes),
        }

    summary_payload: dict[str, Any] = {
        "ok": True,
        "output_dir": str(output_dir.resolve()) if args.output else None,
        "architecture": fitted_full["architecture"],
        "compute_backend": effective_backend,
        "model_version": model_version,
        "artifact_hash": artifact_hash,
        "validation_status": validation_status,
        "evaluated_folds": len(evaluated_folds),
        "evaluated_windows": n_rows,
        "brier_score": brier,
        "brier_skill": brier_skill,
    }
    if s3_pull_meta is not None:
        summary_payload["s3_pull"] = s3_pull_meta
    if s3_push_meta is not None:
        summary_payload["s3_push"] = s3_push_meta
    print(json.dumps(summary_payload, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
