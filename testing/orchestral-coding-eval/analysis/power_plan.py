"""Prospective B planning scenarios. No held-out outcomes or benchmark scores."""

import hashlib
import json
from pathlib import Path
from statistics import stdev

import numpy as np

SEED = 20261223
STUDIES = 10_000
GRID = (24, 63, 126, 150, 168, 180, 192, 216, 300, 384)
DEVELOPMENT = (
    Path(__file__).resolve().parents[1] / "reports/2026-12-23-exit-wait-pairs.json"
)


def vector(sd, mean):
    # One observation is the paired difference in successes among five tries.
    # Split P(|d|=1/5) and P(|d|=2/5) equally. Tilt signs for the null boundary.
    mass = 5 * (sd**2 + mean**2)
    tilt = 5 * mean / 3
    prob = np.array([(mass - tilt) / 2] * 2 + [1 - 2 * mass] + [(mass + tilt) / 2] * 2)
    if sd < 0 or not np.isfinite(prob).all() or prob.min() < 0:
        raise ValueError("infeasible variance or mean")
    return prob


def joint(a, b, rho, mean):
    x, y = vector(a, mean), vector(b, mean)
    if not 0 <= rho <= 1 or (rho and a != b):
        raise ValueError("shared draws require equal marginals")
    # Both deltas always admit a shared Orch count. For example, if Orch
    # solves three times, each peer solves between one and five times.
    return rho * np.diag(x) + (1 - rho) * np.outer(x, y)


def bootstrap_bounds(counts):
    """Exact percentiles of the conditional, stratified bootstrap, in count units.

    Each stratum's histogram is the generating polynomial of one draw. Raise it
    to the stratum size for resampling with replacement, then convolve strata.
    The benchmark itself uses the specified 10,000 paired draws.
    """
    n = int(counts[0, 0].sum())
    if not n or counts.shape[1:] != (3, 5) or not (counts.sum(axis=-1) == n).all():
        raise ValueError("unbalanced strata")
    size = 1 << (12 * n).bit_length()
    freq = np.fft.rfft(counts / n, n=size, axis=-1)
    step = np.prod(freq, axis=1)
    # Integer powers by squaring keep the spectral convolution inexpensive.
    poly = np.ones_like(step)
    power = n
    while power:
        if power % 2:
            poly *= step
        step *= step
        power //= 2
    cdf = np.fft.irfft(poly, n=size, axis=1).cumsum(axis=1)
    return np.stack(
        [(cdf < q - 1e-11).sum(axis=1) - 6 * n for q in (0.025, 0.975)], axis=1
    )


def simulate(total, a, b, rho, mean, studies):
    if total <= 0 or total % 3 or len(a) != 3 or len(b) != 3 or studies <= 0:
        raise ValueError("positive balanced design required")
    rng = np.random.default_rng([SEED, total])
    samples = np.stack(
        [
            rng.multinomial(total // 3, joint(x, y, rho, mean).ravel(), size=studies)
            for x, y in zip(a, b, strict=True)
        ],
        axis=1,
    ).reshape(studies, 3, 5, 5)
    passed = []
    degenerate = np.zeros(studies, dtype=bool)
    for margins in [samples.sum(axis=3), samples.sum(axis=2)]:
        bounds = np.concatenate(
            [bootstrap_bounds(margins[i : i + 256]) for i in range(0, studies, 256)]
        )
        lower, upper = bounds.T
        degenerate |= lower == upper
        # 100 * lower / (5 * total) >= -5 percentage points.
        passed.append((lower < upper) & (4 * lower >= -total))
    both = passed[0] & passed[1]
    return {
        "tasks": total,
        "pi": float(passed[0].mean()),
        "opencode": float(passed[1].mean()),
        "both": float(both.mean()),
        "degenerate": float(degenerate.mean()),
    }


def main():
    data = json.loads(DEVELOPMENT.read_text())
    comparisons = data["comparisons"]
    diff = [comparisons[k]["task_pass@1_difference"] for k in ("pi", "opencode")]
    if len(diff[0]) != 4 or set(diff[0]) != set(diff[1]):
        raise ValueError("unexpected development sample")
    pilot = [stdev(d.values()) for d in diff]
    base = [0.20] * 3
    designs = [
        ("development_scale", [pilot[0]] * 3, [pilot[1]] * 3, 0, 0),
        ("equal_independent", base, base, 0, 0),
        ("equal_correlated", base, base, 0.5, 0),
        ("heterogeneous", [0.15, 0.20, 0.30], [0.15, 0.20, 0.30], 0.5, 0),
        ("higher_variation", [0.30] * 3, [0.30] * 3, 0.5, 0),
        ("null_boundary", base, base, 0.5, -0.05),
    ]
    report = {
        "scope": "Design sensitivity only. No held-out observations, no release verdict, no expansion authorized.",
        "development_proxy": {
            "sha256": hashlib.sha256(DEVELOPMENT.read_bytes()).hexdigest(),
            "paired_task_sd": dict(zip(("pi", "opencode"), pilot, strict=True)),
            "independent_repositories": 1,
            "tasks": 4,
        },
        "prng": "NumPy PCG64",
        "numpy": np.__version__,
        "seed": SEED,
        "simulations_per_cell": STUDIES,
        "strata": ["repair", "feature", "terminal"],
        "margin_pp": 5,
        "bootstrap": "exact conditional percentiles for planning, no repository exclusions simulated",
        "max_monte_carlo_se": 0.5 / STUDIES**0.5,
        "scenarios": {},
    }
    for name, a, b, rho, mean in designs:
        rows = [simulate(size, a, b, rho, mean, STUDIES) for size in GRID]
        report["scenarios"][name] = {
            "pi_sd": a,
            "opencode_sd": b,
            "correlation": rho,
            "true_difference": mean,
            "rows": rows,
        }
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
