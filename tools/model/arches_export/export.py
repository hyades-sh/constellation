"""Export a trained ARCHES bundle (Python files) to one JSON file the Go controller loads.

  python3 tools/model/arches_export/export.py \
      --ppo .../eval_models/seed1/ppo.zip --tree .../eval_models/seed1/decision_tree.joblib \
      --out bundles/seed1/bundle.json --description "meridiana seed1, server cluster"

Needs the libraries the models were saved with: stable-baselines3 2.7.0, scikit-learn 1.7.2, torch.

What is written:
  ppo       the actor only (mlp_extractor.policy_net + action_net): layers of weight/bias and
            activation; the logits are split by action_dims and each part is argmaxed.
            The value network is not needed to act and is left out.
  tree      the column selection in front of the tree, and per node: left/right child (-1 at a
            leaf), feature, threshold, and the predicted joint action at that node
            (classes_[argmax(value)]; joint action = pods_index * len(batch_sizes) + batch_index).
            scikit-learn compares float32(x) <= threshold; the Go code must do the same.
  plus feature version, batch sizes, pod limits, source file hashes and library versions.
"""
import argparse
import hashlib
import json
from importlib import metadata
from pathlib import Path

import numpy as np

FORMAT = 2  # 2: no capacity table (measured per app and cluster by calibration)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def export_ppo(path):
    import torch.nn as nn
    from stable_baselines3 import PPO

    model = PPO.load(path, device="cpu")
    policy = model.policy
    space = model.action_space
    if type(space).__name__ != "MultiDiscrete":
        raise SystemExit(f"expected a MultiDiscrete action space, got {space}")
    if getattr(model, "_vec_normalize_env", None) is not None:
        raise SystemExit("the model normalizes observations; not supported")
    layers, pending = [], None
    for module in list(policy.mlp_extractor.policy_net) + [policy.action_net]:
        if isinstance(module, nn.Linear):
            if pending is not None:
                layers.append(pending)
            pending = dict(weight=module.weight.detach().cpu().numpy().astype(np.float32).tolist(),
                           bias=module.bias.detach().cpu().numpy().astype(np.float32).tolist(),
                           activation="none")
        elif isinstance(module, nn.Tanh):
            pending["activation"] = "tanh"
        else:
            raise SystemExit(f"unsupported layer {module}")
    layers.append(pending)
    return dict(layers=layers, action_dims=[int(n) for n in space.nvec],
                n_inputs=int(model.observation_space.shape[0]))


def export_tree(path):
    import joblib
    pipe = joblib.load(path)
    names = [name for name, _ in pipe.steps]
    if names != ["columntransformer", "decisiontreeclassifier"]:
        raise SystemExit(f"unexpected pipeline steps {names}")
    ct, clf = pipe.steps[0][1], pipe.steps[1][1]
    (_, how, columns), = [t for t in ct.transformers_ if t[0] != "remainder"]
    # a fitted "passthrough" is stored as an identity FunctionTransformer
    identity = how == "passthrough" or (type(how).__name__ == "FunctionTransformer" and how.func is None)
    if not identity or ct.remainder != "drop":
        raise SystemExit(f"expected a passthrough column selection, got {how!r}")
    t = clf.tree_
    leaf_class = clf.classes_[np.argmax(t.value[:, 0, :], axis=1)]
    return dict(columns=[int(c) for c in columns],
                left=t.children_left.tolist(), right=t.children_right.tolist(),
                feature=t.feature.tolist(), threshold=t.threshold.tolist(),
                node_action=[int(c) for c in leaf_class])


# Same values as the ARCHES package (arches.features).
FEATURE_VERSION = 1
BATCH_SIZES = (1, 5, 10, 20)
N_FEATURES = 9


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ppo", required=True)
    p.add_argument("--tree", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--min-pods", type=int, default=1)
    p.add_argument("--max-pods", type=int, default=8)
    p.add_argument("--description", default="")
    args = p.parse_args()

    ppo = export_ppo(args.ppo)
    if ppo["n_inputs"] != N_FEATURES or ppo["action_dims"] != [args.max_pods - args.min_pods + 1, len(BATCH_SIZES)]:
        raise SystemExit(f"PPO shape {ppo['n_inputs']} -> {ppo['action_dims']} does not match the package")
    versions = {}
    for pkg in ("stable-baselines3", "torch", "scikit-learn", "numpy"):
        try:
            versions[pkg] = metadata.version(pkg)
        except metadata.PackageNotFoundError:
            pass
    bundle = dict(
        format=FORMAT, feature_version=FEATURE_VERSION, batch_sizes=list(BATCH_SIZES),
        min_pods=args.min_pods, max_pods=args.max_pods, description=args.description,
        source=dict(ppo=dict(file=Path(args.ppo).name, sha256=sha256(args.ppo)),
                    tree=dict(file=Path(args.tree).name, sha256=sha256(args.tree))),
        exported_with=versions,
        ppo=ppo, tree=export_tree(args.tree))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(bundle, separators=(",", ":")))
    print(f"wrote {out} ({out.stat().st_size / 1024:.0f} KB)")


if __name__ == "__main__":
    main()
