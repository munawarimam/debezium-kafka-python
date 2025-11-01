### Debezium
```
Run Command:
$ docker compose -f debezium/debezium-kafka.yaml up -d

After build complete, you should create the debezium postgres connector, it will capture any changes from the postgres database
$ curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d @pg-connector.json

Check the connector that has been registered
$ curl -X GET http://localhost:8083/connectors

Check the connector is running
$ curl -s localhost:8083/connectors/postgres-connector/status
```