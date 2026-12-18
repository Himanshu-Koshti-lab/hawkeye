# Security

Who may do what, how passwords travel and are stored, and what to check before production. The settings named here
are in [configuration.md](configuration.md#sign-in).

## Users and roles

Every screen needs a sign-in. There are two roles:

| Role | Can |
|---|---|
| `VIEWER` | See every cluster, Live flow, topics, messages (browse, search, live tail), producers, consumer groups, broker configs |
| `ADMIN` | Everything a VIEWER can, plus every change: create, delete and purge topics, add partitions, edit topic and broker configs, produce, reset offsets, delete groups, clean a broker, add and remove clusters |

Roles are checked **on the server**: any request to `/api/**` other than a `GET` needs `ADMIN` and gets `403`
otherwise. The UI shows a VIEWER every cluster as read-only, so the write buttons are disabled and *Add cluster* /
*Remove cluster* are hidden. A cluster marked `read-only` stays read-only for ADMINs too.

Users live in **PostgreSQL** (table `hk_user`, database `hawkeye-dev-host-request-db` from PGaas in kind). Only
**bcrypt** hashes are stored (cost 12, `{bcrypt}$2a$12$…`); a password in readable form exists only inside the
server process for the moment it is checked.

The users in configuration (`hawkeye.security.users`, passwords from `HAWKEYE_ADMIN_PASSWORD` /
`HAWKEYE_VIEWER_PASSWORD`) are **seeds**: each is created the first time Hawkeye starts with it. A blank password
gets a random one, printed in the log once. From then on the database is the source of truth and the env vars are
ignored for that user.

## Sign in with Heimdall

With `HAWKEYE_HEIMDALL_CLIENT_SECRET` set, the login page also offers **Sign in with Heimdall** (OpenID Connect,
authorization code with PKCE; Spring Security `oauth2Login`). Passwords keep working.

- The role comes from the Heimdall account id (`sub`): `HAWKEYE_HEIMDALL_ADMINS` → ADMIN,
  `HAWKEYE_HEIMDALL_VIEWERS` → VIEWER. Any other account is refused, and the login page shows its id for an admin.
- The user is shown and audited under the Heimdall email; there is no Hawkeye password, so **Change password** is
  hidden and `POST /api/auth/password` refuses.
- Sign out ends only the Hawkeye session. Heimdall asks "Continue as …?" next time.
- The ID token is checked by Spring (RS256 against Heimdall's keys, issuer, audience, nonce, expiry).

Setup: register a confidential app `hawkeye` at Heimdall (My apps) with the redirect URIs
`http://localhost:8195/login/oauth2/code/heimdall` (kind), `http://localhost:8095/...` and
`http://localhost:5174/...` (local), then `make heimdall-secret`.

## Password change

Profile menu (your avatar, top right) → **Settings** → **Change password**. Like sign-in, nothing readable leaves the browser:

```
Browser                                              Hawkeye
   │ GET /api/auth/challenge ──────────────────────────▶ │  public key + nonce (single use, 60 s)
   │ current' = encrypt(nonce + "\n" + current)          │
   │ next'    = encrypt(nonce + "\n" + new)              │
   │ POST /api/auth/password  current', next' ─────────▶ │  decrypt both → same nonce? → bcrypt check of current
   │ ◀──────────────────────────────────────────── 204   │  policy → store bcrypt(new) → session id rotated
```

- A **wrong current password counts towards the lockout**, the same as a failed sign-in.
- Policy: at least 12 characters (passphrases welcome), at most 140 bytes (what RSA-OAEP can carry next to the nonce),
  not the current password, not containing the username, at least 4 different characters.
- Plain `password` / `newPassword` fields are rejected (`400 plaintext_password`).
- Inputs are read only at submit and wiped right away; passwords are never kept in React state.

## Lockout and rate limiting

| Guard | Default ([change it](configuration.md#settings)) |
|---|---|
| **Lockout** per account | 5 wrong passwords in a row lock the account for 15 min |
| **Rate limit** per client address | 10 sign-in / password-change attempts per 5 min, then `429` + `Retry-After` |

- The lock is checked **before** the password, so guessing is useless while it lasts. The count resets on a
  successful sign-in, and when a lock starts (the next lock needs another 5 failures).
- The rate limit keys on the TCP peer address, not `X-Forwarded-For` (a client could fake that). Behind a
  `kubectl port-forward` every client is `127.0.0.1`, so they share one budget.
- The lockout message tells the user the account exists and is locked. That is a deliberate trade-off for an
  internal tool: clear feedback beats hiding which usernames exist.
- An ADMIN can't unlock accounts yet; the lock simply expires. (Planned with user management.)

## How the login works

```
Browser                                              Hawkeye
   │ GET /api/auth/csrf ───────────────────────────────▶ │  CSRF token (session-bound)
   │ GET /api/auth/challenge ──────────────────────────▶ │  RSA-2048 public key + nonce (single use, 60 s)
   │ encrypt(nonce + "\n" + password)                    │
   │   Web Crypto RSA-OAEP / SHA-256                     │
   │ POST /api/auth/login  username, credential ───────▶ │  decrypt → check nonce → bcrypt check
   │ ◀────────────────────────────── 204 + session cookie│  (session id rotated, login recorded)
```

- **The password never travels in readable form.** DevTools, proxies and access logs only see the `credential`
  ciphertext. Base64 is used only to put the ciphertext in a form field.
- **No replay**: the nonce is removed from the session on first use and expires after 60s, so a captured request is useless.
- **Plain `password` fields are rejected** (`400 plaintext_password`).
- The password isn't kept in React state, and the field is cleared at submit, so React DevTools doesn't show it either.
- The RSA key pair is generated at startup and kept only in memory. **Run a single replica**.
- Web Crypto only works in a **secure context**: HTTPS, or `localhost`.

What this doesn't protect against: someone with DevTools on the *same* machine can still pause the page's scripts
before encryption, which is true of any web login. Transport security between machines comes from **HTTPS**, so
put Hawkeye behind TLS when it's reachable over a network.

## Sessions

- Server-side HTTP session with an `HttpOnly`, `SameSite=Lax` cookie named `HAWKEYE_SESSION` (not `JSESSIONID`: cookies are
  per host, not per port, so apps on `localhost:<port>` would replace each other's session). Idle timeout is 30 min.
- The session id changes at login (session-fixation protection).
- Unauthenticated API calls get `401`, which sends the UI back to the login page.
- **CSRF** protection is on for every POST (login, logout, password change). The token comes from `/api/auth/csrf`.
- Sessions are in memory: a restart signs everyone out. Changing your password does not end your *other* sessions yet.

## Login details and audit

Every sign-in, failed attempt, lockout, refused attempt and password change is stored in PostgreSQL (table
`hk_login_event`: time, outcome, IP, user agent), so it **survives restarts**. Attempts on unknown usernames are
recorded too. At sign-in, the session stores:

- this login's time, IP and browser
- the previous successful login
- the number of failed attempts since that previous login

`/api/auth/me` returns these, and `/api/auth/history` the signed-in user's own recent events. The sidebar shows
the short version; Settings → **Sign-in details** shows everything plus recent activity.

## Dev quick-login

With `hawkeye.security.dev-quick-login=true` (`HAWKEYE_SECURITY_DEV_QUICK_LOGIN=true`) the login page lists every
account **with its password**, so you can sign in with one tap. A tap still goes through the encrypted login.

- **Off everywhere.** Nothing turns it on: not the jar, the image, `deploy/base/`, the `dev` profile (`make backend`,
  `make run`, `make up`) or the kind dev overlay (which runs the `dev` profile). `/api/auth/dev-accounts` returns `404`
  unless you set it yourself.
- A startup warning is logged when it's on.
- Only seed passwords from configuration that **still match** the stored hash are listed. Pre-hashed `{bcrypt}` seeds
  can't be, and a user disappears from the list once they change their password.

**Never run the `dev` profile on a shared or reachable server.**

## Kafka permissions

Hawkeye talks to Kafka with *its own* client settings, not the signed-in user's. Anyone who can sign in as ADMIN can
do whatever those settings allow on every writable cluster. Give Hawkeye a Kafka user with only the ACLs you need,
and mark clusters that nobody should change from Hawkeye `read-only` ([configuration.md](configuration.md)).

## Production checklist

- [ ] Strong seed passwords via a Kubernetes Secret (`hawkeye-auth`), or pre-hashed `{bcrypt}` values; then change them in the UI
- [ ] Database from PGaas (`hawkeye-db`), only reachable from the cluster
- [ ] Not the `dev` profile, and `HAWKEYE_SECURITY_DEV_QUICK_LOGIN` unset
- [ ] HTTPS in front (Ingress with TLS, or a TLS-terminating proxy)
- [ ] Shared and production clusters `read-only`; a Kafka user with minimal ACLs
- [ ] One replica (in-memory RSA key, sessions and rate-limit counters)

More for a shared deployment: [Taking it to production](initialsetup.md#taking-it-to-production).
