FROM python:3.13-slim
RUN pip install --no-cache-dir "confluent-kafka[avro,json,protobuf,schemaregistry]" grpcio-tools
WORKDIR /app
COPY schemas/ schemas/
RUN python -m grpc_tools.protoc -Ischemas --python_out=. schemas/user_metadata.proto
COPY workload.py .
ENTRYPOINT ["python", "-u", "workload.py"]
