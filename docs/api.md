# API

Everything the UI does is a JSON call under `/api/clusters`. Errors come back as `{"message": "..."}` with a
status code that says what went wrong: 400 invalid, 403 read-only, 404 unknown, 409 already exists, 502/504 the
cluster failed or did not answer.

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
GET    /api/clusters/{id}/topics/{topic}/messages      ?mode=latest|earliest|offset|timestamp&partition=&offset=&timestamp=&limit=&q=
POST   /api/clusters/{id}/topics/{topic}/messages      {key, value, partition, headers:[{key,value}], count}
GET    /api/clusters/{id}/topics/{topic}/messages/stream   server-sent events: new messages
GET    /api/dev/consumers                              {enabled, consumers: [stats]}
POST   /api/dev/consumers                              {clusterId, topic, groupId, offsetReset, delayMs}
POST   /api/dev/consumers/{id}/stop
POST   /api/dev/consumers/{id}/start                   rejoin the group (same client id), from its committed offsets
DELETE /api/dev/consumers/{id}
GET    /api/dev/producers                              {enabled, maxRate, producers: [stats]}
POST   /api/dev/producers                              {clusterId, topic, rate, key, value, partition}
POST   /api/dev/producers/{id}/stop
POST   /api/dev/producers/{id}/start                   same settings and client id; record numbers carry on
DELETE /api/dev/producers/{id}
GET    /api/clusters/{id}/producers                    producers the partition leaders know, by producer id, with their partitions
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
