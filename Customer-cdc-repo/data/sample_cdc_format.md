# Sample CDC Event Format

This file documents the expected structure of CDC JSON events
that the source system emits into ADLS.

Actual data files are NOT stored in this repository.
They are uploaded directly to the ADLS raw container:

  abfss://<container_raw>@<storage_account>.dfs.core.windows.net/customer_updates/

---

## Expected JSON Format

Each file must be newline-delimited JSON (one record per line).
Do NOT use pretty-printed or array format.

```
{"customer_id":"C101","name":"Rahul Sharma","email":"rahul@gmail.com","city":"Delhi","status":"ACTIVE","operation":"INSERT","update_ts":"2026-03-01T09:00:00"}
{"customer_id":"C102","name":"Priya Singh","email":"priya@gmail.com","city":"Mumbai","status":"ACTIVE","operation":"INSERT","update_ts":"2026-03-01T09:05:00"}
```

---

## Field Descriptions

| Field       | Type   | Description                              | Example                  |
|-------------|--------|------------------------------------------|--------------------------|
| customer_id | String | Unique business key from source system   | C101                     |
| name        | String | Customer full name                       | Rahul Sharma             |
| email       | String | Customer email address                   | rahul@gmail.com          |
| city        | String | Customer city                            | Delhi                    |
| status      | String | Customer status — ACTIVE or INACTIVE     | ACTIVE                   |
| operation   | String | CDC operation type — INSERT or UPDATE    | INSERT                   |
| update_ts   | String | Event timestamp in ISO-8601 format       | 2026-03-01T09:00:00      |

---

## Valid Operation Values

| Value  | Meaning                          |
|--------|----------------------------------|
| INSERT | New customer created in source   |
| UPDATE | Existing customer record changed |

Any other operation value will be filtered out in the Silver layer.

---

## Notes

- `update_ts` must follow the format `yyyy-MM-dd'T'HH:mm:ss`
- `customer_id` must not be null or empty
- Duplicate events with the same `(customer_id, update_ts)` are handled by Silver
- Late arriving events are handled via watermark in Silver
