### A `BackupArn` in another region names only the backup stored under that ARN

**What changed** (#1880, measured 2026-12-11). `DescribeBackup`,
`DeleteBackup` and `RestoreTableFromBackup` look a `BackupArn` whose region is
not `server.region` up as written and nowhere else, as the service does. Such
an ARN for a backup of this server's region is `BackupNotFoundException`
"Backup not found: <the ARN as sent>", the text keeping a trailing newline the
lookup trims, and `DeleteBackup` with it keeps the backup. A
`RestoreTableFromBackup` by such an ARN reads the backup first; when nothing
is stored under the ARN and the request has an `SSESpecificationOverride`, an
`ACTIVE` table of the target name is `TableAlreadyExistsException` and the
`CREATING` restore target of the same backup is `TableInUseException`, as on
the service. 1.1.0 rebuilt the ARN in `server.region` first, so any region's
spelling of a backup described, restored and deleted it.

**Who is affected.** Clients that send a backup ARN with a region other than
the server's: rebuild the ARN with `server.region`, or use the ARN that
`CreateBackup` or `ListBackups` returned. Deployments that changed
`server.region` after taking backups: those backups keep the ARN `ListBackups`
reports, which still describes, deletes and restores them; a backup that
`backup sync` adopted from another region's manifest is reached by the ARN in
this server's region that `ListBackups` reports, not by the manifest's. An
in-catalog backup that an earlier release created under a `server.region`
outside `[a-z0-9-]` (such as `LOCAL`) was reachable through another region's
spelling, which 1.1.0 rebuilt in the server's region; its own ARN is refused
as not valid, so no request reaches it now: keep its data by restoring it with
1.1.0 before the upgrade. No catalog migration or configuration change is
required.
