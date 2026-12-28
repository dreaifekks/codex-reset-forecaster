import { sha256, stableStringify } from "../core/hash.mjs";
import { clamp } from "../core/time.mjs";
import {
  DEFAULT_FEATURE_SUPPORT_POLICY,
  assessFeatureSupport,
} from "./feature-support.mjs";

export const FEATURE_TRANSFORM_VERSION = "winsorized-zscore/1";
export const DEFAULT_STANDARDIZED_FEATURE_CLIP = 3;
export const COEFFICIENT_PRIOR_POLICY_VERSION =
  "raw-feature-logit-per-unit/1";

function sigmoid(value) {
  if (value >= 0) return 1 / (1 + Math.exp(-value));
  const exp = Math.exp(value);
  return exp / (1 + exp);
}

function softplus(value) {
  return Math.max(value, 0) + Math.log1p(Math.exp(-Math.abs(value)));
}

function dot(left, right) {
  let result = 0;
  for (let i = 0; i < left.length; i += 1) result += left[i] * right[i];
  return result;
}

function norm(values) {
  let sum = 0;
  for (let i = 0; i < values.length; i += 1) sum += values[i] * values[i];
  return Math.sqrt(sum);
}

function choleskyFactor(matrix) {
  const n = matrix.length;
  let scale = 0;
  for (let i = 0; i < n; i += 1) scale = Math.max(scale, Math.abs(matrix[i][i]));
  if (!Number.isFinite(scale) || scale <= 0) return null;
  const L = Array.from({ length: n }, () => new Float64Array(n));
  let minD = Infinity;
  let maxD = 0;
  for (let r = 0; r < n; r += 1) {
    for (let c = 0; c <= r; c += 1) {
      let v = matrix[r][c];
      for (let k = 0; k < c; k += 1) v -= L[r][k] * L[c][k];
      if (r === c) {
        if (!Number.isFinite(v) || v <= scale * 1e-10) return null;
        L[r][c] = Math.sqrt(v);
        if (L[r][c] < minD) minD = L[r][c];
        if (L[r][c] > maxD) maxD = L[r][c];
      } else {
        L[r][c] = v / L[c][c];
      }
    }
  }
  return { L, conditionEstimate: (maxD / minD) ** 2 };
}

function solveWithFactor(L, rhs) {
  const n = L.length;
  const y = new Float64Array(n);
  for (let r = 0; r < n; r += 1) {
    let v = rhs[r];
    for (let c = 0; c < r; c += 1) v -= L[r][c] * y[c];
    y[r] = v / L[r][r];
  }
  const x = new Array(n);
  for (let r = n - 1; r >= 0; r -= 1) {
    let v = y[r];
    for (let c = r + 1; c < n; c += 1) v -= L[c][r] * x[c];
    x[r] = v / L[r][r];
  }
  return x;
}

function invertFromFactor(factor) {
  const { L, conditionEstimate } = factor;
  const n = L.length;
  const inverse = Array.from({ length: n }, () => new Array(n).fill(0));
  const e = new Float64Array(n);
  for (let b = 0; b < n; b += 1) {
    e[b] = 1;
    const col = solveWithFactor(L, e);
    e[b] = 0;
    for (let r = 0; r < n; r += 1) {
      if (!Number.isFinite(col[r])) return null;
      inverse[r][b] = col[r];
    }
  }
  return { inverse, conditionEstimate };
}

function invertSPD(matrix) {
  const factor = choleskyFactor(matrix);
  return factor ? invertFromFactor(factor) : null;
}

function transform(row, means, scales, clip = Infinity) {
  const out = new Array(row.length + 1);
  out[0] = 1;
  for (let i = 0; i < row.length; i += 1) {
    out[i + 1] = clamp((row[i] - means[i]) / scales[i], -clip, clip);
  }
  return out;
}

function standardization(examples, featureCount) {
  const rows = examples.flatMap((ex) => ex.type === "event_interval" ? ex.rows : [ex.row]);
  const means = new Array(featureCount).fill(0);
  const denom = Math.max(1, rows.length);
  for (const row of rows) {
    for (let j = 0; j < featureCount; j += 1) means[j] += row[j];
  }
  for (let j = 0; j < featureCount; j += 1) means[j] /= denom;
  const scales = new Array(featureCount).fill(0);
  for (const row of rows) {
    for (let j = 0; j < featureCount; j += 1) scales[j] += (row[j] - means[j]) ** 2;
  }
  for (let j = 0; j < featureCount; j += 1) {
    scales[j] = Math.sqrt(scales[j] / denom);
    if (scales[j] < 1e-8) scales[j] = 1;
  }
  return { means, scales };
}

function buildPrepared(examples, means, scales, clip) {
  return examples.map((ex) => {
    if (ex.type === "negative") {
      return { isEvent: false, u: 1, x: transform(ex.row, means, scales, clip) };
    }
    const xs = ex.rows.map((r) => transform(r, means, scales, clip));
    const exposures = ex.rows.map((_, k) => clamp(Number(ex.exposures?.[k] ?? 1), 0, 1));
    return { isEvent: true, u: 1, xs, exposures };
  });
}

function evaluate(prepared, weights, lambda, priors, needHessian) {
  const d = weights.length;
  let nll = 0;
  const grad = new Array(d).fill(0);
  const hess = needHessian
    ? Array.from({ length: d }, () => new Float64Array(d))
    : null;
  for (let i = 0; i < prepared.length; i += 1) {
    const item = prepared[i];
    const u = item.u;
    if (!item.isEvent) {
      const x = item.x;
      const eta = dot(weights, x);
      const h = sigmoid(eta);
      nll += u * softplus(eta);
      const g = u * h;
      for (let r = 0; r < d; r += 1) grad[r] += g * x[r];
      if (hess) {
        const w = u * h * (1 - h);
        for (let r = 0; r < d; r += 1) {
          const wr = w * x[r];
          const hr = hess[r];
          for (let c = 0; c <= r; c += 1) hr[c] += wr * x[c];
        }
      }
    } else {
      const { xs, exposures } = item;
      let cumH = 0;
      const hs = new Float64Array(xs.length);
      for (let k = 0; k < xs.length; k += 1) {
        const eta = dot(weights, xs[k]);
        hs[k] = sigmoid(eta);
        cumH += exposures[k] * softplus(eta);
      }
      const S = Math.exp(-cumH);
      const P = clamp(-Math.expm1(-cumH), 1e-15, 1);
      const cRatio = S / P;
      nll -= u * Math.log(P);
      const v = new Float64Array(d);
      for (let k = 0; k < xs.length; k += 1) {
        const akhk = exposures[k] * hs[k];
        const xk = xs[k];
        for (let r = 0; r < d; r += 1) v[r] += akhk * xk[r];
      }
      const gc = -u * cRatio;
      for (let r = 0; r < d; r += 1) grad[r] += gc * v[r];
      if (hess) {
        const sp2 = (u * S) / (P * P);
        for (let r = 0; r < d; r += 1) {
          const vr = sp2 * v[r];
          const hr = hess[r];
          for (let c = 0; c <= r; c += 1) hr[c] += vr * v[c];
        }
        for (let k = 0; k < xs.length; k += 1) {
          const w = -u * cRatio * exposures[k] * hs[k] * (1 - hs[k]);
          const xk = xs[k];
          for (let r = 0; r < d; r += 1) {
            const wr = w * xk[r];
            const hr = hess[r];
            for (let c = 0; c <= r; c += 1) hr[c] += wr * xk[c];
          }
        }
      }
    }
  }
  for (let j = 1; j < d; j += 1) {
    const diff = weights[j] - priors[j];
    nll += 0.5 * lambda * diff * diff;
    grad[j] += lambda * diff;
    if (hess) hess[j][j] += lambda;
  }
  if (hess) {
    for (let r = 0; r < d; r += 1) {
      for (let c = 0; c < r; c += 1) hess[c][r] = hess[r][c];
    }
  }
  return { nll, grad, hess };
}

function newtonDirection(hess, grad) {
  const d = grad.length;
  const negGrad = grad.map((g) => -g);
  let damping = 0;
  for (let attempt = 0; attempt < 12; attempt += 1) {
    const mat = damping === 0
      ? hess
      : hess.map((row, r) => {
          const copy = Float64Array.from(row);
          copy[r] += damping;
          return copy;
        });
    const factor = choleskyFactor(mat);
    if (factor) {
      const dir = solveWithFactor(factor.L, negGrad);
      if (dir.every(Number.isFinite) && dot(grad, dir) < 0) return dir;
    }
    damping = damping === 0 ? 1e-4 : damping * 10;
  }
  return negGrad;
}

export function trainLogisticHazard(examples, featureNames, options = {}) {
  if (!Array.isArray(examples) || examples.length === 0) {
    throw new Error("Training examples are required");
  }
  const eventCount = examples.filter((ex) => ex.type === "event_interval").length;
  if (eventCount === 0) {
    throw new Error("At least one confirmed event interval is required");
  }
  const baseLambda = options.lambda ?? 2;
  const maxIterations = options.maxIterations ?? 2500;
  const gradientTolerance = options.gradientTolerance ?? 1e-5;
  const objectiveTolerance = options.objectiveTolerance ?? 1e-10;
  const initialStep = options.initialStep ?? options.learningRate ?? 1;
  const hessianStep = options.hessianStep ?? 1e-4;
  const standardizedFeatureClip =
    options.standardizedFeatureClip ?? DEFAULT_STANDARDIZED_FEATURE_CLIP;


  if (!Number.isFinite(initialStep) || initialStep <= 0) {
    throw new RangeError("Optimizer initial step must be positive");
  }
  if (!Number.isFinite(gradientTolerance) || gradientTolerance <= 0) {
    throw new RangeError("Optimizer gradient tolerance must be positive");
  }
  if (!Number.isFinite(objectiveTolerance) || objectiveTolerance <= 0) {
    throw new RangeError("Optimizer objective tolerance must be positive");
  }
  if (!Number.isFinite(hessianStep) || hessianStep <= 0) {
    throw new RangeError("Numerical Hessian step must be positive");
  }
  if (!Number.isFinite(standardizedFeatureClip) || standardizedFeatureClip <= 0) {
    throw new RangeError("Standardized feature clip must be positive");
  }

  const configuredPriors = options.coefficientPriors ?? {};
  const featureSupport = assessFeatureSupport(
    examples,
    featureNames,
    options.featureSupportPolicy ?? DEFAULT_FEATURE_SUPPORT_POLICY,
  );
  const activeFeatureIndices = featureSupport.features
    .filter((f) => f.status === "active")
    .map((f) => f.feature_index);
  const activeFeatureNames = activeFeatureIndices.map((i) => featureNames[i]);
  const projectRow = (row) => activeFeatureIndices.map((i) => row[i]);
  const fittedExamples = examples.map((ex) =>
    ex.type === "event_interval"
      ? { ...ex, rows: ex.rows.map(projectRow) }
      : { ...ex, row: projectRow(ex.row) },
  );

  const scaleNorm = Math.max(1, examples.length);
  const lambda = baseLambda > 0
    ? baseLambda * Math.max(1, activeFeatureNames.length / Math.max(1, eventCount))
    : 0;

  const { means: activeMeans, scales: activeScales } = standardization(
    fittedExamples,
    activeFeatureNames.length,
  );
  const activePriors = [
    0,
    ...activeFeatureNames.map((name, i) => Number(configuredPriors[name] ?? 0) * activeScales[i]),
  ];

  const totalRows = fittedExamples.reduce((sum, ex) => sum + (ex.rows?.length ?? 1), 0);
  const prevalence = clamp(eventCount / Math.max(1, totalRows), 1e-5, 1 - 1e-5);
  const activeWeights = [...activePriors];
  activeWeights[0] = Math.log(prevalence / (1 - prevalence));

  const prepared = buildPrepared(
    fittedExamples,
    activeMeans,
    activeScales,
    standardizedFeatureClip,
  );

  let state = evaluate(prepared, activeWeights, lambda, activePriors, true);
  let iterations = 0;
  let gradNorm = norm(state.grad) / scaleNorm;
  let converged = gradNorm <= gradientTolerance;
  let stopReason = converged ? "gradient_tolerance" : "max_iterations";

  while (!converged && iterations < maxIterations) {
    const dir = newtonDirection(state.hess, state.grad);
    const dirDeriv = dot(state.grad, dir);
    let step = 1;
    let nextWeights = null;
    let nextEval = null;
    while (step >= 1e-12) {
      nextWeights = activeWeights.map((v, i) => v + step * dir[i]);
      nextEval = evaluate(prepared, nextWeights, lambda, activePriors, false);
      if (
        Number.isFinite(nextEval.nll) &&
        nextEval.nll <= state.nll + 1e-4 * step * dirDeriv
      ) {
        break;
      }
      step *= 0.5;
    }
    if (step < 1e-12 || !nextEval) {
      stopReason = "line_search_failed";
      break;
    }
    const objChange = Math.abs(state.nll - nextEval.nll) / scaleNorm;
    activeWeights.splice(0, activeWeights.length, ...nextWeights);
    state = evaluate(prepared, activeWeights, lambda, activePriors, true);
    iterations += 1;
    gradNorm = norm(state.grad) / scaleNorm;
    if (gradNorm <= gradientTolerance) {
      converged = true;
      stopReason = "gradient_tolerance";
    } else if (
      objChange <= objectiveTolerance * (1 + Math.abs(state.nll / scaleNorm)) &&
      gradNorm <= Math.max(gradientTolerance * 10, 1e-4)
    ) {
      converged = true;
      stopReason = "objective_tolerance";
    }
  }

  const inverseResult = invertSPD(state.hess);
  const means = featureNames.map((_, i) => {
    const ai = activeFeatureIndices.indexOf(i);
    return ai === -1 ? 0 : activeMeans[ai];
  });
  const scales = featureNames.map((_, i) => {
    const ai = activeFeatureIndices.indexOf(i);
    return ai === -1 ? 1 : activeScales[ai];
  });
  const rawCoefficientPriors = [
    0,
    ...featureNames.map((name, i) =>
      activeFeatureIndices.includes(i) ? Number(configuredPriors[name] ?? 0) : 0,
    ),
  ];
  const coefficientPriors = rawCoefficientPriors.map(
    (v, i) => (i === 0 ? v : v * scales[i - 1]),
  );
  const weights = [
    activeWeights[0],
    ...featureNames.map((_, i) => {
      const ai = activeFeatureIndices.indexOf(i);
      return ai === -1 ? 0 : activeWeights[ai + 1];
    }),
  ];
  const covariance = inverseResult
    ? Array.from({ length: featureNames.length + 1 }, (_, fullRow) =>
        Array.from({ length: featureNames.length + 1 }, (_, fullCol) => {
          const ar = fullRow === 0 ? 0 : activeFeatureIndices.indexOf(fullRow - 1) + 1;
          const ac = fullCol === 0 ? 0 : activeFeatureIndices.indexOf(fullCol - 1) + 1;
          if ((ar === 0 && fullRow !== 0) || (ac === 0 && fullCol !== 0)) return 0;
          return inverseResult.inverse[ar][ac];
        }),
      )
    : null;
  const uncertainty = inverseResult
    ? {
        status: "available",
        method: "inverse_observed_analytical_hessian",
        condition_estimate: inverseResult.conditionEstimate,
      }
    : {
        status: "unavailable",
        method: "inverse_observed_analytical_hessian",
        reason: "observed_hessian_not_positive_definite_or_singular",
      };

  const trained = {
    family: "ridge_logistic_discrete_time_hazard",
    feature_names: featureNames,
    means,
    scales,
    weights,
    covariance,
    uncertainty,
    lambda,
    coefficient_prior_policy: COEFFICIENT_PRIOR_POLICY_VERSION,
    raw_coefficient_priors: rawCoefficientPriors,
    coefficient_priors: coefficientPriors,
    feature_support: {
      ...featureSupport,
      features: featureSupport.features.map((f) => ({
        ...f,
        configured_raw_prior: Number(configuredPriors[f.feature_name] ?? 0),
        applied_raw_prior: rawCoefficientPriors[f.feature_index + 1],
      })),
    },
    feature_transform: {
      version: FEATURE_TRANSFORM_VERSION,
      standardized_feature_clip: standardizedFeatureClip,
    },
    iterations,
    converged,
    stop_reason: stopReason,
    objective: state.nll / scaleNorm,
    gradient_norm: gradNorm,
    optimizer: {
      method: "newton_cholesky_analytical",
      initial_step: initialStep,
      gradient_tolerance: gradientTolerance,
      objective_tolerance: objectiveTolerance,
      hessian_step: hessianStep,
    },
    event_count: eventCount,
    example_count: examples.length,
    training_data_hash: sha256(stableStringify(examples)),
    fitted_training_data_hash: sha256(stableStringify(fittedExamples)),
  };
  trained.artifact_hash = sha256(stableStringify(trained));
  return trained;
}

export function predictHazard(model, row) {
  const x = transform(
    row,
    model.means,
    model.scales,
    model.feature_transform?.standardized_feature_clip ?? Infinity,
  );
  const linear = dot(model.weights, x);
  const probability = sigmoid(linear);
  if (
    model.calibrator &&
    (
      model.calibrator.method !== "identity" ||
      model.calibrator_version !== model.calibrator.version
    )
  ) {
    throw new Error("Unsupported or inconsistent model calibrator");
  }
  if (model.covariance === null || model.uncertainty?.status === "unavailable") {
    return {
      probability,
      interval80: null,
      uncertainty: {
        status: "unavailable",
        reason: model.uncertainty?.reason ?? "model_covariance_unavailable",
      },
    };
  }
  let variance = 0;
  for (let l = 0; l < x.length; l += 1) {
    for (let r = 0; r < x.length; r += 1) {
      variance += x[l] * (model.covariance?.[l]?.[r] ?? 0) * x[r];
    }
  }
  const standardError = Math.sqrt(Math.max(0, variance));
  const critical80 = 1.2815515655446004;
  return {
    probability,
    interval80: [
      sigmoid(linear - critical80 * standardError),
      sigmoid(linear + critical80 * standardError),
    ],
    uncertainty: { status: "available" },
  };
}
