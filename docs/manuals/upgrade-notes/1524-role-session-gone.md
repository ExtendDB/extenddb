### a request signed by a role session that is no longer stored is refused

**What changed** (#1524). A request signed with a role session's credentials
is refused when authorization finds the session no longer stored, which
happens when the session is removed between authentication's read of the key
and authorization's read of the session: by a DeleteRole on this server or on
another that shares the catalog, or on MongoDB by the TTL index on a database
clock ahead of the server's. A server that holds the session in its caches
when another server deletes the role evaluates with the session's own cached
data until those entries refresh (with the default cache settings, 30
seconds under traffic and 60 at most), and then authentication refuses the
key. The answer is
`UnrecognizedClientException` with `The security token included in the
request is invalid.`, the answer authentication gives once it no longer finds
the key, and the answer Amazon DynamoDB gives for a session access key that
does not resolve. 1.1.0 evaluated such a request with the role's policies and
tags alone, without the session policy, the session tags and
`aws:TokenIssueTime`, so it could allow a request the session policy denied.
When the role was created again under its name, it evaluated the request with
the new role's policies.

**Who is affected.** Clients that keep using a role session's credentials
after the session's role was deleted, or after MongoDB removed the session.
Such a request that 1.1.0 allowed, or refused with `AccessDeniedException`,
is now answered with `UnrecognizedClientException`. A request signed by a
session that is still stored is answered as before. No catalog migration or
configuration change is required.
