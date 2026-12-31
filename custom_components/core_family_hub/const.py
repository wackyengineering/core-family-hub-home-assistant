"""Constants for the CORE Family Hub companion integration."""

DOMAIN = "core_family_hub"
PROTOCOL_VERSION = 1

CONF_BRIDGE_URL = "bridge_url"
CONF_CONNECTION_ID = "connection_id"
CONF_CONNECTOR_SECRET = "connector_secret"
CONF_PAIRING_CODE = "pairing_code"
CONF_REALTIME_KEY = "realtime_key"
CONF_REALTIME_URL = "realtime_url"
CONF_TENANT_ID = "tenant_id"
CONF_WAKE_TOPIC = "wake_topic"

DEFAULT_BRIDGE_URL = (
    "https://jypnnfkajewpiyekvsxi.supabase.co/functions/v1/"
    "home-assistant-bridge"
)
RECONCILIATION_SECONDS = 60 * 60
# When only Realtime is down, recover pending work before the 45-second
# camera startup timeout and 90-second command expiry.
DISCONNECTED_RECOVERY_SECONDS = 30
BRIDGE_RETRY_CAP_SECONDS = 5 * 60
FULL_STATE_RECONCILIATION_SECONDS = 24 * 60 * 60
COMMAND_PULL_LIMIT = 25
CAMERA_REQUEST_PULL_LIMIT = 5
STATE_BATCH_SECONDS = 0.75
STATE_RETRY_CAP_SECONDS = 30
# Ordinary sensor telemetry does not need sub-minute fidelity in a family
# dashboard. State changes remain event-driven, but a one-minute coalescing
# window sends only the newest value for each sensor and keeps controls/alerts
# on the separate low-latency worker above.
TELEMETRY_BATCH_SECONDS = 60
TELEMETRY_RETRY_CAP_SECONDS = 5 * 60
STARTUP_RECONCILIATION_SECONDS = 10
MAX_STATE_BATCH = 500

TELEMETRY_DOMAINS = frozenset({"sensor"})

SUPPORTED_DOMAINS = frozenset(
    {
        "light",
        "switch",
        "fan",
        "climate",
        "sensor",
        "binary_sensor",
        "cover",
        "scene",
        "camera",
    }
)
