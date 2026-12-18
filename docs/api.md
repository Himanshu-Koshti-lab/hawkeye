# API

Everything the UI does is a JSON call under `/api/clusters`. Errors come back as `{"message": "..."}` with a
status code that says what went wrong: 400 invalid, 401 not signed in, 403 read-only cluster or not an ADMIN,
404 unknown, 409 already exists, 502/504 the cluster failed or did not answer.

Every call needs a signed-in session (cookie). `GET`s are open to every user; anything else needs the `ADMIN` role
and a CSRF token in the header that `/api/auth/csrf` names. Sign-in sends the password encrypted, never as plain
text ([security.md](security.md#how-the-login-works)):

```text
GET    /api/auth/csrf                                  {headerName, token}
GET    /api/auth/challenge                             {publicKey, nonce}: RSA-OAEP key and single-use nonce
POST   /api/auth/login                                 form: username, credential = RSA(nonce + "\n" + password) → 204 + session
GET    /api/auth/options                               {heimdall}: whether "Sign in with Heimdall" is on (public)
GET    /oauth2/authorization/heimdall                  starts Sign in with Heimdall (redirect); back on / or /?signin=not-allowed|cancelled|failed
POST   /api/auth/logout
GET    /api/auth/me                                    user, roles, admin, this and the previous sign-in, policy, provider (password|heimdall)
GET    /api/auth/history?limit=15                      your recent sign-ins, failures and password changes
POST   /api/auth/password                              form: current, next (both encrypted with one nonce)
GET    /api/auth/dev-accounts                          seed accounts for quick sign-in (only with HAWKEYE_SECURITY_DEV_QUICK_LOGIN=true, else 404)
```

Clusters:

```text
GET    /api/clusters                                   clusters
POST   /api/clusters                                   {name, bootstrapServers, readOnly}
POST   /api/clusters/test                              {bootstrapServers} → cluster id, brokers, topics (adds nothing)
DELETE /api/clusters/{id}                              (clusters added in the UI only)
GET    /api/clusters/{id}/overview                     brokers, controller, counts
GET    /api/clusters/{id}/brokers/{broker}/configs
PUT    /api/clusters/{id}/brokers/{broker}/configs     {name, value}   value null = remove the override
GET    /api/clusters/{id}/topics?internal=false
POST   /api/clusters/{id}/topics                       {name, partitions, replicationFactor, configs}
GET    /api/clusters/{id}/topics/{topic}               partitions, leaders, ISR, offsets
DELETE /api/clusters/{id}/topics/{topic}
POST   /api/clusters/{id}/topics/{topic}/partitions    {count}
POST   /api/clusters/{id}/topics/{topic}/purge         ?broker= only the partitions that broker leads (Live flow's clean)
GET    /api/clusters/{id}/topics/{topic}/configs
PUT    /api/clusters/{id}/topics/{topic}/configs       {name, value}
GET    /api/clusters/{id}/topics/{topic}/consumers     groups reading it, with lag
GET    /api/clusters/{id}/topics/{topic}/producers     producers that wrote in the last 5 min: [{producerId, epoch, transactional, name, nameSource, lastTimestamp, partitions: [{partition, records, lastTimestamp}]}]
GET    /api/clusters/{id}/topics/{topic}/downstream    Live flow's chain: [{from, group, to, producerId, producerName}], an app reading `from` in `group` and writing `to` under the same name, up to 3 topics deep (cached 10 s)
GET    /api/clusters/{id}/topics/{topic}/messages      ?mode=latest|earliest|offset|timestamp&partition=&offset=&timestamp=&limit=&q=
POST   /api/clusters/{id}/topics/{topic}/messages      {key, value, partition, headers:[{key,value}], count}
GET    /api/clusters/{id}/topics/{topic}/messages/stream   server-sent events: new messages
GET    /api/clusters/{id}/producers                    producers the partition leaders know, by producer id, with their partitions
GET    /api/clusters/{id}/generator                    Generate Events: {enabled, maxRate, presets: [{id, name, description, defaultTopic, scenarios: [{id, label, hint, valid}], example}], streams: [{topic, preset, rate, invalidPercent, startedAt, sent, failed, lastError}]}
POST   /api/clusters/{id}/generator/start              {topic, preset, rate, invalidPercent}: a stream on that topic (replaces a running one)
POST   /api/clusters/{id}/generator/stop               {topic}
POST   /api/clusters/{id}/generator/send               {topic, preset, scenario, count}: count (1-1000) events of one scenario now -> {sent}
GET    /api/clusters/{id}/groups                       each with its active consumers (client id, host, partitions)
GET    /api/clusters/{id}/groups/{group}
POST   /api/clusters/{id}/groups/{group}/reset         {topic, to: earliest|latest}
DELETE /api/clusters/{id}/groups/{group}
```

Example, sending 100 test orders:

```bash
curl -X POST localhost:8095/api/clusters/local/topics \
  -H 'Content-Type: application/json' -d '{"name":"orders","partitions":3,"replicationFactor":3}'
curl -X POST localhost:8095/api/clusters/local/topics/orders/messages \
  -H 'Content-Type: application/json' -d '{"key":"order-{{n}}","value":"{\"id\":{{n}}}","count":100}'
```
