KAFKA MAT

- KAFKA MAT - mat is abbrevated as Monitoring and Alerts Tools

Description:

Kafka MAT - give the flexibility to configure the Kafka and use this tool for the Monitoring the Performance, metrics of topics and groups, not just monitoring it will also give the use the flexibility to create schedule an alert in the runtime. 

- the app is build with RUST and Python for any backend support and React for the UI

- The installation and maintainability is very less

- feature packed to for monitoring and managing you kafka at you cost


Scopes
- The app should have very flexible dashboard setup to monitor the kafka  topics and subscriptions

- the message, count, the speed and everything else required around it 

- The app can work on two modes - realtime and flexi

--- realtime 
    - enabling this feature will capture the data in memory and only be able to retrive the data for last 24 hours and loses the ability to no schedule any alert over the metrics

--- flexi - Recommended
    - this feature will enable you to configure this data base and retrive the data upto 30 days 
    - this feature will enable the alert create features


--- how ofter the data will be refreshed every 10seconds once

--- the application can installed using the uv commange or clone and use this with the DockerFile

--- There should be option to create custom dashboard and make it like canvas board

--- the should be view for the shema registry as well

** this should be ultimate tool for the kafka ** with all the scope

- The app should work for all the type kafka. we need to test with google managed kafka

Kafka deployment types
Type	Description
Apache Kafka (Self-managed)	You install, configure and manage Kafka yourself.
Managed Kafka	Cloud provider manages Kafka infrastructure.
Kafka-compatible services	Services offering Kafka protocol compatibility.
Examples:
- Apache Kafka
- Confluent Cloud
- Google Cloud Managed Service for Apache Kafka


Documentation

- [Docs](README.md): getting started, configuration, deployment (Docker, uv, Helm) and user guide.

License

- [Apache License 2.0](../LICENSE)
