# CORE Family Hub for Home Assistant

This custom integration securely connects Home Assistant to
[CORE Family Hub](https://core.wackyengineering.com). The companion makes an
outbound connection. Your Home Assistant port and access token stay private.

## Updating an existing installation

CORE requires **v0.2.10 or later**. In HACS, open CORE Family Hub, install
the update and restart Home Assistant. Keep your existing integration and
pairing. Older releases may say the connector was revoked when CORE requests
an update. Update first, then check the connection in CORE.

## Install with HACS

1. Install [HACS](https://www.hacs.xyz/docs/use/download/download/) if needed.
2. Add this repository to HACS as an Integration custom repository.
3. Download CORE Family Hub and restart Home Assistant.
4. Open Settings → Devices & services → Add integration → CORE Family Hub.
5. In CORE, open Settings → Integrations → Home Assistant and create a pairing
   code. Enter that code in Home Assistant.

CORE may also provide a My Home Assistant button that opens this repository
directly in HACS.

## Manual recovery installation

Copy `custom_components/core_family_hub` into the Home Assistant config
directory, restart Home Assistant, and add the integration under Devices &
services. HACS is recommended because it also manages updates.

## Supported devices

Version 0.2.10 sends ongoing state updates only for entities marked visible in
CORE. The integration supports lights, switches, fans, climate entities, sensors,
binary sensors, cameras, covers and scenes. Each entity has its own visibility
setting. You can show a camera and leave its motion detection hidden.

In CORE, open Settings → Integrations → Home Assistant to choose what to show.
CORE keeps a catalog of names, rooms, IDs and types so owners can find hidden
entities. **Check status** requests one reading without enabling updates.
Showing an entity requests its current state immediately. Control and shared
display permissions remain separate. Visible controls, camera requests and
binary alerts keep their fast updates. Ordinary visible sensor readings are
grouped once a minute.

Diagnostic entities appear only in the discovery count. Configuration entities
and entities disabled or hidden in Home Assistant stay local.

After upgrading, restart Home Assistant. Your existing pairing carries over.

## Automatic pause and resume

After 30 days without recorded CORE activity in your household, v0.2.10
pauses state and inventory uploads. This leaves your Home Assistant devices
and automations running locally. The companion stays paired and listens for
CORE to wake it.

When anyone in your household opens CORE or interacts with a shared display,
the companion refreshes the inventory and the current readings for visible
devices. If the connection is interrupted, the next successful check-in also
recovers the selection. You do not need to pair again.

Some device integrations do not correctly identify their internal settings as
configuration entities. CORE applies a narrow fallback for recognized Auto-off,
Auto-update, status LED, sleep-mode, and lock-setting switches so those helpers
stay local while the primary light, fan, or switch remains available.

Report integration issues in this repository. CORE application support and
documentation remain at [core.wackyengineering.com](https://core.wackyengineering.com).
