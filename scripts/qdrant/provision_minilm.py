"""Provision pinned MiniLM files reproducibly, without a manual model cache."""

import argparse
import fcntl
import json
import os
from pathlib import Path

from travel_intelligence.qdrant.indexing import (
    local_model_fingerprint,
    local_model_path,
)
from travel_intelligence.qdrant.provisioning import load_provisioning_configs

# Files consumed by this approved Transformer + pooling model. Do not export/
# reserialize them: paths and dependency versions must not change artifact bytes.
ARTIFACTS = (
    "model.safetensors",
    "config.json",
    "config_sentence_transformers.json",
    "modules.json",
    "sentence_bert_config.json",
    "tokenizer.json",
    "tokenizer_config.json",
    "special_tokens_map.json",
    "1_Pooling/config.json",
)


def provision_local_model(config, target: Path):
    target = target.resolve()
    model = config["model"]
    request = {"repo_id": model["id"], "revision": model["revision"]}
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.with_name(target.name + ".provision.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if target.exists():
            if any(not (target / name).is_file() for name in ARTIFACTS):
                raise RuntimeError("existing model is incomplete; refusing overwrite")
            receipt = target / ".request.json"
            if receipt.exists() and json.loads(receipt.read_text()) != request:
                raise RuntimeError("managed model request differs; choose a new path")
            return {
                "status": "SKIP_EXISTING"
                if receipt.exists()
                else "EXISTING_LOCAL_UNMANAGED",
                "fingerprint": local_model_fingerprint(target),
            }
        from huggingface_hub import hf_hub_download

        stage = target.with_name("." + target.name + ".provisioning")
        stage.mkdir(exist_ok=True)
        marker = stage / ".request.json"
        if marker.exists() and json.loads(marker.read_text()) != request:
            raise RuntimeError("model provisioning request changed; staging preserved")
        marker.write_text(json.dumps(request, sort_keys=True))
        for filename in ARTIFACTS:
            hf_hub_download(**request, filename=filename, local_dir=stage)
        fingerprint = local_model_fingerprint(stage)
        os.rename(stage, target)
        return {"status": "PROVISIONED", "fingerprint": fingerprint}


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    _, config, _ = load_provisioning_configs()
    target = local_model_path(config, Path(__file__).resolve().parents[2])
    print(
        json.dumps(
            {"path": str(target), **provision_local_model(config, target)},
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
