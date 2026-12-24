# Step 3: ARCHES in Go (decision part) + parity with the Python package

Status: **done, 21 Dec 2026.** `go test ./internal/arches/` also clean on the Mac (Go 1.26).

Goal: `internal/arches` makes, for the same metrics, the same decision as the Python package
`meridiana/packages/arches` v0.3.0: same pods, batch size, expert, context, floor value. Training
stays in Python; Go only runs the frozen models. No Kubernetes, no Redis in this step.

## Part A: export (Python, run in Claude's workspace; meridiana is read-only)
- [x] `tools/arches_export/export.py`: reads a bundle (`ppo.zip`, `decision_tree.joblib`,
      `capacity*.json`) and writes **one JSON bundle**:
  - PPO actor only (`mlp_extractor.policy_net` + `action_net`): 9 → 64 → 64 (tanh) → 12 logits,
    split [8 pod choices][4 batch choices], argmax each. No observation normalization (checked:
    `VecNormalize(norm_obs=False)`).
  - Decision tree: the pipeline's column selection, `tree_` arrays (left, right, feature,
    threshold, value) and `classes_` (joint action = pods_index * 4 + batch_index).
  - Capacity table (batch × pods), feature version 1, batch sizes, min/max pods, source hashes.
- [x] Golden files for the Go tests, written by the Python package itself:
  - expert outputs (PPO logits + action, tree action) for the observations of the recorded runs
  - full controller replays of recorded cluster runs (`results/cluster/feedback` seed1 for the
    fixed rule, `results/cluster/main_seed1/arches-full__*` for the learned selector), step by step:
    input metrics → decision (pods, batch, expert, context, proposed, floor, reason)
  - the learned selector's random draws are recorded, so Go replays the same exploration

## Part B: Go (`internal/arches`)
- [x] features (9 inputs, log1p scales, 1- and 5-minute peaks), contexts (queue / stable /
      changing: backlog > 1000, CV of the last minute < 0.1), capacity table + floor
      (`C(B,N) >= 1.1 · incoming + backlog / 60`), step reward
- [x] experts: MLP forward pass and tree walk by hand. Tree inputs compared as **float32**, as
      scikit-learn does (otherwise values right at a threshold can go the other way)
- [x] selection: fixed rule; learned (per-context running mean, exploration
      0.1·exp(−backlog/1000)/√n, switch margin 0.05, correction-aware credit); random numbers
      come through a small interface so tests can feed the recorded draws
- [x] `Arches.Decide(metrics) → Decision`, and `State()/LoadState()` (same JSON as Python)
- [x] Parity tests: experts on every recorded observation; full replays; report any mismatch

## Question before starting
- [x] Where do exported bundles live? Proposal: `bundles/<name>/bundle.json` in the repository
      (small: two 64-unit layers and one tree), since the agent needs them at run time.
      CLAUDE.md currently says "never commit models"; that rule was meant for `forecasting/`.

## Not in this step
Agent, router, measuring a live queue, retraining.

## Review
- Exported `bundles/seed1/bundle.json` (136 KB) from meridiana `eval_models/seed1` (ppo.zip,
  decision_tree.joblib) and capacity.json + capacity_high.json, with stable-baselines3 2.7.0,
  scikit-learn 1.7.2, torch 2.16, numpy 2.0.2. PPO: 9 → 64 → 64 (tanh) → 12, dims [8, 4]. Tree: 1021
  nodes, depth 10, reads features [0, 3, 4, 5, 6, 7, 8] (not the two peaks); 24 of the 32 joint
  actions occur as classes. The fitted "passthrough" column selection is an identity
  FunctionTransformer; export.py accepts that.
- Golden files (`internal/arches/testdata/`, 1.5 MB gzip) from the Python package: 9 ARCHES-Fixed
  runs (results/cluster/feedback, 2146 steps), 9 ARCHES runs (results/cluster/main_seed1
  arches-full, 2146 steps, 2173 random draws recorded), 9162 expert observations (all observations
  of the replays + 5000 random).
- Result (Go 1.24, Claude's workspace): **every step identical** in all 18 replays (pods, batch,
  expert, context, proposal, floor, reason), final learned values identical (|Δ| < 1e-9), PPO and
  tree actions identical on all 9162 observations, largest PPO logit difference 3.8e-06.
- Go API: `LoadBundle(path)`, `New(bundle, Options{Policy, StepSeconds, SLOMS, ...})`,
  `Decide(Metrics) (Decision, error)`, `State()` / `LoadState()` (same JSON as Python).
- Not measured yet: decision time and memory in Go.
- Decided: `bundles/` is committed (CLAUDE.md updated).

- 21 Dec 2026, user: `tools/arches_export/golden.py` deleted. The test data in `internal/arches/testdata/` stays and the tests still run; it can no longer be regenerated.
