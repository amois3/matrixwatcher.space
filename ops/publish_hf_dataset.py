#!/usr/bin/env python3
"""Publish the exported Matrix Watcher Parquet dataset to Hugging Face Hub.

Requires `huggingface_hub` and authentication (`HF_TOKEN` or `huggingface-cli login`).
Never uploads raw operational logs, private keys, or config.json.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-id", default="amois3/matrix-watcher-multidomain")
    parser.add_argument("--folder", type=Path, default=Path("exports/hf_dataset"))
    parser.add_argument("--message", default="Update Matrix Watcher multi-domain Parquet dataset")
    args = parser.parse_args()

    from huggingface_hub import HfApi, get_token

    # The weekly job calls this script on every server. Without a token it says
    # so and stops, instead of failing the whole job.
    token = os.environ.get("HF_TOKEN") or get_token()
    if not token:
        print("Dataset not published: no Hugging Face token (set HF_TOKEN)")
        return

    api = HfApi(token=token)
    api.create_repo(repo_id=args.repo_id, repo_type="dataset", exist_ok=True)
    api.upload_folder(
        folder_path=str(args.folder),
        repo_id=args.repo_id,
        repo_type="dataset",
        commit_message=args.message,
    )
    print(f"Published dataset to https://huggingface.co/datasets/{args.repo_id}")


if __name__ == "__main__":
    main()
