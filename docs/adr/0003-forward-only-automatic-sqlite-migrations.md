---
status: accepted
---

# Use forward-only automatic SQLite migrations

At daemon startup under the installation lock, OMQueue automatically migrates supported older SQLite schemas in a transaction before opening the Queue-protocol socket, first creating a consistent private backup and retaining only the latest pre-migration backup. It refuses schemas newer than the daemon and never attempts an automatic downgrade; automatic forward migration keeps user services operable after upgrades, while the backup also protects against a logically incorrect migration that commits successfully.
