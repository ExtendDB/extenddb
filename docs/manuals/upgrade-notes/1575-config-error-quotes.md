### config file errors no longer quote the offending line, and `destroy` hides the MongoDB password

**What changed** (#1441). A TOML syntax error in the config file now reads `TOML syntax error at line N, column M: <kind> (the line is not shown)`, where 1.1.0 printed the line, which can hold a password or a connection string. A syntax error in a JSON, YAML or RON config file keeps the kind and the position 1.1.0 printed and leaves out any text of the file; one in a file of any other format (JSON5, INI) reads `the file does not parse (the line is not shown)`. A password or connection string of the wrong type is refused without its value. `--extenddb-pass` that differs from the config file's password on Cassandra says `values redacted` and names neither. `extenddb destroy` prints the MongoDB connection string without its password.

**Who is affected.** Scripts that match the old text of these messages. No configuration or catalog change is required.
