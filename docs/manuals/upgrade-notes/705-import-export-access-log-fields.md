### The import and export access record quotes its table name and path

**What changed** (#772, closes #705). ImportTable and ExportTableToPointInTime log the file they read or write in one record, `import/export file access`. Its `table_name` and `resolved_path` fields are now written in their Debug form, which escapes control characters. A path that holds a line break stays on its one log line. In the text format each value is quoted (`table_name="orders"`). In the JSON format each value is that quoted, escaped text inside the JSON string (`"table_name":"\"orders\""`). 1.1.0 wrote both values as given (`table_name=orders`, `"table_name":"orders"`).

**Who is affected.** A log pipeline that parses the `table_name` or `resolved_path` field of that record. Nothing in ExtendDB reads these fields. No catalog migration or configuration change is required.
