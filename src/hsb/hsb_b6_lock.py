"""B6 — write configs/hsb_protocol_lock.json (protocol v1.1 §10.1). Run in the kernel after B2/B3 on the current VM.
argv: root hsb_v1_fingerprint_json b3_checks_json out_json"""
import sys, json, hashlib, datetime, os
root, fp_json, b3_json, out = sys.argv[1:5]
def sha(p): return hashlib.sha256(open(os.path.join(root, p), "rb").read()).hexdigest()
FILES = ["docs/hsb_protocol.md", "src/hsb/hsb_core.py", "src/hsb/hsb_b2_dataset.py", "src/hsb/hsb_b3_counts.py",
         "src/hsb/hsb_b5_a8_extract.py", "src/hsb/hsb_c_infer_records.py", "src/hsb/hsb_c_infer_models.py",
         "src/hsb/hsb_c_eval_join.py", "src/hsb/hsb_c_evaluate.py", "src/models/baseline_v2/regional_lr_core.py",
         "reports/hsb/dev_selection.csv", "reports/hsb/dev_selection_sensitivity.json"]
b3 = json.load(open(b3_json))
lock = {
  "lock_version": "1.0", "created_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
  "protocol": "docs/hsb_protocol.md v1.1",
  "sha256": {f: sha(f) for f in FILES},
  "data": {"task10_fingerprint": "f6cb238aec3574cfc806a427e00bd787a42b9c17ca89d6a0934a1a28092871af",
           "hsb_v1": json.load(open(fp_json)), "count_cube_checksum": b3.get("cube_checksum")},
  "comparator_v2": {"t1_predictions": "data/features/task11_v2_32f6340a068f_predictions",
                    "t1_predictions_fingerprint": "167996d0dd0214bc31e93c18d815f30ece035e63a868339af7a3bcef6f8a4ea5",
                    "t2_model": "models/task11_v2_32f6340a068f_2014_08",
                    "t2_model_fingerprint": "efece4b1519c70604c779a16259bc78c566828010021187c4fd811134c6950db",
                    "core": "regional_lr_core 0.2.0", "core_sha256": "3d78c1ba68bfbe41f91de4bb7d93f96b0c96e5d0a295f32e6a13efa0c6cea5fa",
                    "expected_t1": {"mean_region_accuracy": 59.6361, "pickup_accuracy": 91.4734}},
  "models": {"A3": {"alpha": 8.0, "K": 6}, "A4": {"alpha": 8.0, "K": 6, "scheme": "tb10", "order": "time"},
             "A8": {"engine": "lightgbm 4.6.0", "num_leaves": 127, "learning_rate": 0.1, "min_data_in_leaf": 100,
                    "max_rounds": 500, "early_stopping": "30 rounds on val-A", "train_sample": 5000000, "seed": 2026}},
  "inference": {"primary_ci": "paired spatial block bootstrap, quadtree level 4, synchronized across months",
                "B": 10000, "seed": 2026, "sensitivity": ["block level 5", "region bootstrap B=1000 (v1.0)"],
                "sesoi_pp": 1.0, "holm_family": 7},
  "manifest": {
    "T1_A3_vs_V2": "primary T1", "T2_A3_AUG_FIT_vs_V2": "primary T2", "T2_A3_POOL_FIT_vs_V2": "secondary",
    "T2_A3_AUG_FULL_vs_V2": "sensitivity", "T2_A3_POOL_FULL_vs_V2": "sensitivity",
    "T1_A4_vs_V2": "exploratory", "T1_A8_vs_V2": "exploratory", "T1_A4_vs_A3": "exploratory", "T1_A8_vs_A3": "exploratory",
    "T2_A4_AUG_FIT_vs_V2": "exploratory", "T2_A8_AUG_FIT_vs_V2": "exploratory",
    "T2_A4_AUG_FIT_vs_A3": "exploratory", "T2_A8_AUG_FIT_vs_A3": "exploratory"},
  "h1_rule": "intersection-union over T1 and T2-primary; 3x3 matrix of protocol v1.1 section 6.2",
  "owner_signoff": "Owner delegated all B6 decisions to the agent on 2026-12-13 ('phân tích rồi quyết định')."}
json.dump(lock, open(out, "w"), indent=1)
print("LOCK_WRITTEN", out, hashlib.sha256(open(out, "rb").read()).hexdigest())
