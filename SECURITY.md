If you discover a security vulnerability in Bucket, please email <code>security (at) weirdgloop.org</code> with step-by-step instructions to reproduce the issue. We'll send you some RuneScape Wiki merch (probably a scarf!) and possibly a bug bounty payout.

Bug bounty payouts are solely at Weird Gloop's discretion, but will usually range between $200 and $2000, depending on the severity and type of vulnerability, and the level of access required to exploit it.

**Examples of high-severity vulnerabilities:**
* Leak of credentials or user data
* SQL injection
* Remote code execution/Privilege escalation

**Examples of moderate-severity vulnerabilities:**
* Cross-site scripting (such as on Special:Bucket, `action=bucket`, and Bucket namespace pages)
* Denial-of-service (see "Not eligible" section)
* Writing persistent data to Bucket's database through an API call

**Not eligible:**
* **Bucket's API (action=bucket) runs arbitrary Lua:** This is intentional. Bucket's API behaves similarly to the public `action=scribunto-console` endpoint added by Scribunto. Scribunto's endpoint requires a CSRF token, but anyone can get one (anonymous callers can pass `+\`). Scribunto's engine (which Bucket uses) has an allowlist of globals, prevents bytecode execution, and has other measures to sandbox queries.
* **Resource use within limits:** Lua calls are bounded by Scribunto's [configured limits](https://www.mediawiki.org/wiki/Extension:Scribunto#Configuration). SQL queries are bounded by `$wgBucketMaxQueryExecutionTime`. Each page parse is bounded by `$wgBucketMaxPageExecutionTime`. Queries that stay within these limits are not a vulnerability.

You are welcome to test your vulnerability on our [dev wiki](https://en_rsmetawiki.dev.weirdgloop.org/). **Do not** test exploits on our production wikis (runescape.wiki, minecraft.wiki, etc).

Bugs in Bucket code that are not security vulnerabilities won't be eligible for the bug bounty program, but we appreciate reports on [GitHub](https://github.com/weirdgloop/mediawiki-extensions-Bucket/issues).

For security reports unrelated to Bucket, see [Report a security issue](https://meta.weirdgloop.org/w/Report_a_security_issue).
