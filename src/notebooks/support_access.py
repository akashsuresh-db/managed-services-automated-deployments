# Databricks notebook source
# MAGIC %md
# MAGIC # Time-boxed support access (run as access_sp)
# MAGIC | action | effect |
# MAGIC |---|---|
# MAGIC | `grant`  | adds `user_name` to support_active and to the client's group for `hours`, logged against `ticket_id` |
# MAGIC | `revoke` | removes both memberships for `ticket_id` and drops that ticket's support tables |
# MAGIC | `expire` | safety net (hourly): revokes every grant past its expiry and drops support tables older than `retention_hours` |
# MAGIC
# MAGIC Every change is recorded in `gov.sec.support_access`. When the zone's groups are synced
# MAGIC from the identity provider (`groups_managed_by: idp`), membership cannot be changed in
# MAGIC Databricks: the job records the request, prints the change to make in the IdP, and the
# MAGIC safety net fails (alerts) while an expired grant is still in effect.
# MAGIC Account-group changes use the account API with the access_sp OAuth secret stored in the
# MAGIC `fp_access` secret scope (`client_id`, `client_secret`).

# COMMAND ----------
import datetime as dt
import json
P = ["action", "ticket_id", "client", "user_name", "hours", "retention_hours", "gov_catalog", "gov_schema",
     "account_host", "account_id", "support_active", "groups_managed_by",
     "clients", "secret_scope", "common_catalog", "common_schema"]
for p in P:
    dbutils.widgets.text(p, "")
a = {p: dbutils.widgets.get(p) for p in P}
log = f"`{a['gov_catalog']}`.`{a['gov_schema']}`.support_access"
idp = a["groups_managed_by"] == "idp"
clients = json.loads(a["clients"] or "{}")   # client -> catalog, schema, support schema, groups
now = dt.datetime.utcnow()
esc = lambda s: s.replace("'", "''")  # noqa: E731

def account():
    from databricks.sdk import AccountClient
    return AccountClient(host=a["account_host"], account_id=a["account_id"],
                         client_id=dbutils.secrets.get(a["secret_scope"], "client_id"),
                         client_secret=dbutils.secrets.get(a["secret_scope"], "client_secret"))

def membership(op, user, groups):
    """Add/remove `user` in account groups; in idp mode print the IdP change instead."""
    if idp:
        print(f"IdP change required: {op} {user} in {groups}")
        return
    from databricks.sdk.service.iam import Patch, PatchOp, PatchSchema
    acc = account()
    uid = next(iter(acc.users.list(filter=f'userName eq "{user}"'))).id
    for g in groups:
        gid = next(iter(acc.groups.list(filter=f'displayName eq "{g}"'))).id
        acc.groups.patch(gid, schemas=[PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP],
                         operations=[Patch(op=PatchOp.ADD, path="members", value=[{"value": uid}])] if op == "add"
                         else [Patch(op=PatchOp.REMOVE, path=f'members[value eq "{uid}"]')])

def groups_for(client):
    return [a["support_active"], *clients.get(client, {}).get("groups", [])]

def drop_support_tables(client=None, ticket=None, older_than_hours=None):
    for key, loc in clients.items():
        if client is not None and key != client:
            continue
        cat, sup = loc["catalog"], loc["support"]
        rows = spark.sql(f"SELECT table_name, created FROM `{cat}`.information_schema.tables "
                         f"WHERE table_schema = '{sup}'").collect()
        for r in rows:
            old = older_than_hours is not None and r.created < now - dt.timedelta(hours=older_than_hours)
            mine = ticket is not None and ticket.lower().replace("-", "_") in r.table_name.lower()
            if old or mine:
                spark.sql(f"DROP TABLE IF EXISTS `{cat}`.`{sup}`.`{r.table_name}`")
                print(f"dropped {cat}.{sup}.{r.table_name}")

# COMMAND ----------
action = a["action"]
if action == "grant":
    assert a["ticket_id"] and a["client"] and a["user_name"], "grant needs ticket_id, client and user_name"
    hours = int(a["hours"] or 24)
    assert 0 < hours <= 72, "support access is limited to 72 hours"
    assert a["client"] in clients, f"unknown client {a['client']} in this zone/env"
    membership("add", a["user_name"], groups_for(a["client"]))
    spark.sql(f"""INSERT INTO {log} VALUES ('{esc(a['ticket_id'])}', '{esc(a['client'])}', '{esc(a['user_name'])}',
        current_timestamp(), current_timestamp() + INTERVAL {hours} HOURS, NULL,
        '{'REQUESTED_IN_IDP' if idp else 'ACTIVE'}', 'granted by fp_support_access')""")
    print(f"{a['user_name']} -> {a['client']} for {hours}h on ticket {a['ticket_id']} "
          f"(name support tables with the ticket id, e.g. {clients.get(a['client'], {}).get('support', 'support')}.{a['ticket_id'].lower().replace('-', '_')}_analysis)")

elif action == "revoke":
    rows = spark.sql(f"SELECT * FROM {log} WHERE ticket_id = '{esc(a['ticket_id'])}' AND revoked_at IS NULL").collect()
    for r in rows:
        membership("remove", r.user_name, groups_for(r.client))
        drop_support_tables(client=r.client, ticket=r.ticket_id)
    spark.sql(f"UPDATE {log} SET revoked_at = current_timestamp(), status = 'REVOKED' "
              f"WHERE ticket_id = '{esc(a['ticket_id'])}' AND revoked_at IS NULL")
    print(f"revoked {len(rows)} grant(s) for ticket {a['ticket_id']}")

elif action == "expire":
    rows = spark.sql(f"SELECT * FROM {log} WHERE revoked_at IS NULL AND expires_at < current_timestamp()").collect()
    for r in rows:
        membership("remove", r.user_name, groups_for(r.client))
        drop_support_tables(client=r.client, ticket=r.ticket_id)
    if rows:
        spark.sql(f"UPDATE {log} SET revoked_at = current_timestamp(), status = "
                  f"'{'EXPIRED_REMOVE_IN_IDP' if idp else 'EXPIRED'}' "
                  f"WHERE revoked_at IS NULL AND expires_at < current_timestamp()")
    drop_support_tables(older_than_hours=int(a["retention_hours"] or 72))
    if idp and rows:
        raise AssertionError(f"{len(rows)} expired support grant(s) must be removed in the identity provider: "
                             f"{[(r.ticket_id, r.user_name, r.client) for r in rows]}")
    print(f"expired {len(rows)} grant(s)")
else:
    raise ValueError(f"unknown action {action!r}: grant | revoke | expire")
