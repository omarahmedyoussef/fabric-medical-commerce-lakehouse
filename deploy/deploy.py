"""Publishes the workspace/ items to a Fabric workspace with Microsoft's fabric-cicd library.

fabric-cicd rewrites logical IDs (notebook -> lakehouse bindings, pipeline ->
notebook references) to the IDs of the target workspace, and applies the
environment values in parameter.yml (SQL endpoint used by Direct Lake).

    python deploy/deploy.py --environment DEV
Auth: a service principal with Contributor on the workspace (AZURE_TENANT_ID,
AZURE_CLIENT_ID, AZURE_CLIENT_SECRET) or your own az login.
"""
import argparse
import os
from pathlib import Path

from azure.identity import ClientSecretCredential, DefaultAzureCredential
from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items

ROOT = Path(__file__).resolve().parents[1]

ap = argparse.ArgumentParser()
ap.add_argument("--environment", default="DEV", choices=["DEV", "PROD"])
ap.add_argument("--workspace-id", default=os.getenv("FABRIC_WORKSPACE_ID"))
args = ap.parse_args()

if os.getenv("AZURE_CLIENT_SECRET"):
    credential = ClientSecretCredential(os.environ["AZURE_TENANT_ID"], os.environ["AZURE_CLIENT_ID"],
                                        os.environ["AZURE_CLIENT_SECRET"])
else:
    credential = DefaultAzureCredential()

workspace = FabricWorkspace(
    workspace_id=args.workspace_id,
    environment=args.environment,
    repository_directory=str(ROOT / "workspace"),
    item_type_in_scope=["Lakehouse", "Notebook", "DataPipeline", "SemanticModel"],
    token_credential=credential,
)
publish_all_items(workspace)
unpublish_all_orphan_items(workspace)
print(f"Deployed to {args.environment} ({args.workspace_id})")
