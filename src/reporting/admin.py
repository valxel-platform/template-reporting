"""reporting-admin: check, migrate, status, rebuild <table>, expire.

check     reporting.yaml against the contracts and the product's data class (what G4 approved)
migrate   create or extend the store's tables, their row-level security and the reader role
status    each table's generation and row count
rebuild   empty a table and read its topic from the start again (a new consumer group)
expire    remove rows untouched for longer than each table's retention_days (run daily)
grant-tenant <login> <tenant>    let a report login see a tenant's rows (the only way it sees any)
revoke-tenant <login> <tenant>   take that away
tenants   which report logins see which tenants
"""

from __future__ import annotations

import sys
from typing import TextIO

from valxel.audit import Actor, Auditor

from .component import COMPONENT
from .config import ConfigError, load
from .connect import database_url
from .contracts import Contracts
from .pgstore import PgStore, migrate
from .settings import Settings
from .store import Store


def main(
    argv: list[str] | None = None,
    *,
    store: Store | None = None,
    out: TextIO = sys.stdout,
    audit: Auditor | None = None,
) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    s = Settings()
    contracts = Contracts.load(s.contracts_dir)
    try:
        cfg = load(s.config_path, contracts, s.data_class)
    except ConfigError as exc:
        print(exc, file=out)
        return 1
    cmd = args[0] if args else "check"
    if cmd == "check":
        print(f"reporting.yaml is valid: {len(cfg.tables)} tables, {len(cfg.destinations)} destinations", file=out)
        return 0
    if cmd == "connectors":
        from .connectors import render

        lake = {k: v for k, v in (("warehouse", s.lake_warehouse), ("database", s.lake_database)) if v}
        print(
            render(cfg, namespace=s.connect_namespace or "<namespace>", cluster=s.connect_cluster, lake=lake),
            file=out,
            end="",
        )
        return 0
    if cmd == "migrate":
        migrate(database_url(s), cfg, contracts, s.pg_role)
        print("Migrated.", file=out)
        return 0
    st = store or PgStore(database_url(s), cfg, s.pg_role)

    def audited(action: str, table: str, **details: object) -> None:
        """Who changed the store, and what: the person running the command, or the component."""
        from .app import auditor

        who = Actor(id=s.actor, type="user") if s.actor else Actor(id=COMPONENT, type="service")
        (audit or auditor(s)).record(action, actor=who, resource=("reporting_table", [table]), details=dict(details))

    if cmd == "status":
        for name in cfg.tables:
            print(f"{name}: generation {st.generation(name)}, {len(st.rows(name))} rows", file=out)
        return 0
    if cmd == "rebuild" and len(args) > 1 and args[1] in cfg.tables:
        gen = st.rebuild(args[1])
        audited("reporting.table.rebuilt", args[1], generation=gen)
        print(f"{args[1]}: emptied; generation {gen} reads its topic from the start", file=out)
        return 0
    if cmd == "expire":
        for name, t in cfg.tables.items():
            if t.retention_days:
                removed = st.expire(name, t.retention_days)
                audited("reporting.rows.expired", name, removed=removed, retention_days=t.retention_days)
                print(f"{name}: removed {removed} rows", file=out)
        return 0
    if cmd in ("grant-tenant", "revoke-tenant", "tenants"):
        if not isinstance(st, PgStore):
            print("Tenant grants live in the product's Postgres.", file=out)
            return 1
        if cmd == "tenants":
            for login, tenant in st.tenant_grants():
                print(f"{login}: {tenant}", file=out)
            return 0
        if len(args) != 3 or not all(args[1:]):
            print(f"usage: reporting-admin {cmd} <login> <tenant>", file=out)
            return 2
        login, tenant = args[1], args[2]
        changed = True
        if cmd == "grant-tenant":
            st.grant_tenant(login, tenant)
        else:
            changed = st.revoke_tenant(login, tenant)
        who = Actor(id=s.actor, type="user") if s.actor else Actor(id=COMPONENT, type="service")
        from .app import auditor

        (audit or auditor(s)).record(
            f"reporting.tenant.{'granted' if cmd == 'grant-tenant' else 'revoked'}",
            actor=who,
            resource=("reporting_login", [login]),
            details={"tenant": tenant, "changed": changed},
        )
        print(f"{login}: {'can' if cmd == 'grant-tenant' else 'can no longer'} see {tenant}", file=out)
        return 0
    print(__doc__, file=out)
    return 2
