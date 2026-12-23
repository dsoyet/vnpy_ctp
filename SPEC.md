# CTP gateway

Keep the standard vn.py gateway API and existing CTP 6.7.11 SDK bindings.
Use the native login, trading day, instrument, market, order and trade
callbacks. Retry transient authentication errors 7 and 8 after 15 and 60
seconds on the same front only. Never replay order actions on recovery.
Isolate account and position queries by request ID. Only a successful final
callback for the current complete batch may confirm empty positions.
Reject malformed or unmapped nonzero positions. Handle commission queries
with bounded waits and rate limits. Validate native order increments and
SHFE/INE close offsets without broadening supported orders.

Consumers control permissions, available positions, snapshot freshness,
persistent history and reconciliation. Keep Windows x64 native wheel support.
