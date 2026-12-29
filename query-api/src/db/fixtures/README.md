# FlareDB HTTP profile receipts

`flaredb-profile-native-http.json` is a copy of a native three-table FlareDB
SQL profile response. SHA256:
`15234c3fb2045c64e077f7dde25cee8c40bdc086c0e9c5918f3766cf760b469e`. Its two
rows contain all 22 stored profile fields, native string arrays, event-time
timestamps and completed-session average 5.0/null. It is HTTP decoding evidence,
not a deployment or recovery result.

`flaredb-profile-scalar-http.json` is preserved unchanged historical scalar-engine
evidence (SHA256 `cc171843ed9352dfec7e10ba2ccfc28475c4ba57f384042db2399894f2920719`).
It encodes profile arrays inside strings and includes deferred metadata.
It is now a negative regression: current consumers must reject that transport,
even when the embedded text is valid JSON. No scalar receipt was rewritten or
promoted to native List evidence. `changed_fields` is outside the approved22
field contract and has no special decoder path.
