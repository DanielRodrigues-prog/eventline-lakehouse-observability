"""Explicit public artifact release to an existing, verified Free Static Web App.

Requires review/consent and a genuine smoke receipt; never creates resources.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from azure_guard import Target, verify_sql, verify_static, cli_json


def validate_release(site, receipt):
    site=Path(site)
    if site.is_symlink() or not site.is_dir():
        raise ValueError("Select the generated public site directory, not a symlink")
    files=list(site.iterdir())
    if len(files)!=1 or files[0].name!="index.html" or files[0].is_symlink() or not files[0].is_file():
        raise ValueError("Release must contain exactly one generated index.html")
    artifact=files[0].read_bytes()
    if len(artifact)>5*1024**2:
        raise ValueError("Static release exceeds the project 5 MiB cap")
    proof=json.loads(Path(receipt).read_text())
    if (proof.get("backend")!="Azure SQL Database" or proof.get("reconciliation") is not True
        or proof.get("matches_local_reference") is not True or proof.get("synthetic") is not True
        or proof.get("sha256")!=hashlib.sha256(artifact).hexdigest()):
        raise ValueError("Azure smoke receipt missing/mismatched; do not release")
    if b"Azure SQL Database warehouse" not in artifact or b"synthetic" not in artifact.lower():
        raise ValueError("Artifact lacks Azure synthetic-report markers")
    return site.resolve()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site",required=True)
    parser.add_argument("--receipt",required=True)
    parser.add_argument("--confirm-public-synthetic",action="store_true")
    args=parser.parse_args()
    try:
        if not args.confirm_public_synthetic:
            raise ValueError("Explicit public synthetic release confirmation is required")
        site=validate_release(args.site,args.receipt)
        target=Target.from_env()
        verify_sql(target)
        status=verify_static(target)
        app=os.environ["AZURE_STATIC_WEB_APP"]
        # Retrieve token in memory from the exact guarded resource; never stdout, argv or files.
        secret=cli_json(["staticwebapp","secrets","list","--subscription",target.subscription,
                         "--resource-group",target.group,"--name",app])
        token=(secret.get("properties") or {}).get("apiKey")
        if not isinstance(token,str) or not token:
            raise RuntimeError("Deployment credential unavailable")
        env={k:v for k,v in os.environ.items() if k not in ("AZURE_SQL_PASSWORD","AZURE_SQL_USERNAME","SWA_CLI_DEPLOYMENT_TOKEN")}
        env["SWA_CLI_DEPLOYMENT_TOKEN"]=token
        # Explicitly use prebuilt content, production environment and existing app.
        # stdin closed: never fall through to interactive provisioning.
        r=subprocess.run(["swa","deploy",str(site),"--env","production","--no-use-keychain",
                          "--app-name",app,"--subscription-id",target.subscription,"--resource-group",target.group],
                         env=env,stdin=subprocess.DEVNULL,capture_output=True,timeout=180)
        if r.returncode:
            raise RuntimeError("SWA deploy failed or was blocked; inspect target before retry, no fallback")
        verify_static(target)
        print(json.dumps({"deploy_command_succeeded":True,"verified_free_sku":True,"hostname":status["hostname"],
                          "note":"Confirm live HTTPS page and compare contents before claiming deployment complete"}))
        return 0
    except (ValueError,RuntimeError,OSError,subprocess.SubprocessError) as exc:
        print(f"Stopped: {type(exc).__name__}. No paid fallback. Inspect the expected resource before retrying.",file=sys.stderr)
        return 1


if __name__=="__main__":
    raise SystemExit(main())
