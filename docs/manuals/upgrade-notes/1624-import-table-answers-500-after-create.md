### ImportTable answers 500 for a transient storage error after it created its table

**What changed** (#1624). On every backend, ImportTable answers 500 `InternalServerError` instead of 503 `ServiceUnavailable` for a transient storage error after it created its table. By then the table exists, so a retry of the same ImportTable would not find the same state. Other errors after the CreateTable keep their answers. A table that another client deleted still answers 400 `ResourceNotFoundException`, and an item the backend refuses still answers 400 `ValidationException`.

**Who is affected.** Clients, alarms and dashboards that read the status of ImportTable answers on SQLite, MongoDB or Cassandra. The PostgreSQL import path raises no transient storage error after the CreateTable. No catalog migration or configuration change is required.
