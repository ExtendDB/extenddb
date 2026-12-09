### Two export warnings write the path escaped

**What changed** (#1793). `ExportTableToPointInTime` logs a warning when the server cannot sync the directory of an export file, and another when it cannot remove the file of a failed export. Both warnings held the path as it was. They now hold it in its Debug form, so the text log format writes the path in quotes, with control characters such as line feed and escape escaped.

**Who is affected.** Operators who read these two warnings with a script see `path` quoted. No catalog migration or configuration change is required.
