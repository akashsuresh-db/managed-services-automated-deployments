"""Pure-Python contract definition (no Spark import) — shared by pipelines and CI tests."""
CONTRACT_SPEC: dict[str, list[tuple[str, str, bool]]] = {
    # (column, type, nullable)
    "gl_entries": [
        ("entry_id", "string", False), ("entity_code", "string", True), ("posting_date", "date", True),
        ("account_code", "string", True), ("account_category", "string", True),  # REVENUE|COGS|OPEX|OTHER
        ("cost_center", "string", True), ("amount", "decimal", True), ("currency", "string", True),
    ],
    "ap_invoices": [
        ("invoice_id", "string", False), ("vendor_id", "string", True), ("vendor_name", "string", True),
        ("invoice_date", "date", True), ("due_date", "date", True), ("paid_date", "date", True),
        ("amount", "decimal", True), ("currency", "string", True), ("status", "string", True),  # OPEN|PAID
    ],
}
KEYS = {"gl_entries": "entry_id", "ap_invoices": "invoice_id"}
DEFAULTED = {"currency"}  # filled from clients.yml when a mapping omits it
# System columns stamped on every silver row. `client` is the ONE client column of every
# client table: the release job tags it client_scope = client_id (config/release.yml).
CLIENT_COLUMN = "client"
SYSTEM_COLUMNS_SPEC: list[tuple[str, str, bool]] = [
    (CLIENT_COLUMN, "string", False), ("source_type", "string", True), ("_ingested_at", "timestamp", True),
]
