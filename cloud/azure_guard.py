"""Read-only, fail-closed Azure resource guards. No create/update/delete paths."""
from dataclasses import dataclass
import json
import os
import re
import subprocess

FREE_MAX_BYTES = 32 * 1024**3


def _env(name, pattern):
    value = os.environ.get(name, "")
    if not re.fullmatch(pattern, value):
        raise ValueError(f"Missing or invalid {name}")
    return value


@dataclass(frozen=True)
class Target:
    subscription: str
    group: str
    server: str
    database: str

    @classmethod
    def from_env(cls):
        return cls(_env("AZURE_SUBSCRIPTION_ID", r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"),
                   _env("AZURE_RESOURCE_GROUP", r"[A-Za-z0-9_.()-]{1,90}"),
                   _env("AZURE_SQL_SERVER", r"[a-z0-9][a-z0-9-]{0,61}[a-z0-9]"),
                   _env("AZURE_SQL_DATABASE", r"[A-Za-z0-9_-]{1,100}"))

    @property
    def id(self):
        return f"/subscriptions/{self.subscription}/resourceGroups/{self.group}/providers/Microsoft.Sql/servers/{self.server}/databases/{self.database}"

    @property
    def swa_id(self):
        app = _env("AZURE_STATIC_WEB_APP", r"[A-Za-z0-9-]{1,60}")
        return f"/subscriptions/{self.subscription}/resourceGroups/{self.group}/providers/Microsoft.Web/staticSites/{app}"


def cli_json(args):
    try:
        result = subprocess.run(["az",*args,"--output","json","--only-show-errors"],
                                check=True,capture_output=True,text=True,timeout=90)
        return json.loads(result.stdout)
    except (OSError,subprocess.SubprocessError,ValueError) as exc:
        # Azure read errors might contain authenticated metadata: report type, not raw output.
        raise RuntimeError("Azure CLI could not verify target; stop without fallback") from exc


def sql_config_errors(doc, target):
    problems = []
    if not isinstance(doc,dict):
        return ["Missing Azure SQL resource JSON"]
    if str(doc.get("id","")).casefold()!=target.id.casefold():
        problems.append("wrong resource identity")
    if doc.get("useFreeLimit") is not True:
        problems.append("free allowance not explicitly enabled")
    if doc.get("freeLimitExhaustionBehavior") != "AutoPause":
        problems.append("free-limit exhaustion behavior is not AutoPause")
    sku=doc.get("sku") or {}
    if sku.get("tier")!="GeneralPurpose" or sku.get("name")!="GP_S_Gen5":
        problems.append("not verified General Purpose Gen5 serverless")
    size=doc.get("maxSizeBytes")
    if type(size) is not int or not 0 < size <= FREE_MAX_BYTES:
        problems.append("max database storage exceeds or does not verify 32 GiB cap")
    # Local backup redundancy prevents accidental geo-redundant supporting config.
    if doc.get("requestedBackupStorageRedundancy") != "Local":
        problems.append("local backup redundancy not verified")
    if doc.get("status") not in ("Online","Paused"):
        problems.append("database state is not Online or idle Paused")
    if doc.get("elasticPoolId"):
        problems.append("elastic pool configured")
    return problems


def verify_sql(target):
    doc=cli_json(["sql","db","show","--subscription",target.subscription,
                  "--resource-group",target.group,"--server",target.server,"--name",target.database])
    problems=sql_config_errors(doc,target)
    if problems:
        raise RuntimeError("Azure free configuration rejected: "+"; ".join(problems))
    return {"verified":True,"tier":doc["sku"]["name"],"free_limit":True,
            "exhaustion_behavior":"AutoPause","status":doc["status"],"max_size_bytes":doc["maxSizeBytes"]}


def verify_static(target):
    app=_env("AZURE_STATIC_WEB_APP",r"[A-Za-z0-9-]{1,60}")
    doc=cli_json(["staticwebapp","show","--subscription",target.subscription,
                  "--resource-group",target.group,"--name",app])
    if (str(doc.get("id","")).casefold()!=target.swa_id.casefold()
        or (doc.get("sku") or {}).get("name")!="Free"):
        raise RuntimeError("Static Web Apps exact resource / Free SKU not verified")
    return {"verified":True,"sku":"Free","hostname":doc.get("defaultHostname")}
