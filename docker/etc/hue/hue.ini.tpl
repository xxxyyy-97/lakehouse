[desktop]
secret_key=${HUE_SECRET_KEY}
http_host=0.0.0.0
http_port=8888
time_zone=UTC
dev=true

[[database]]
engine=postgresql_psycopg2
host=iceberg-db
port=5432
user=${HUE_DB_USER}
password=${HUE_DB_PASSWORD}
name=${HUE_DB_NAME}

[notebook]
show_notebooks=true

[[interpreters]]

[[[trino]]]
name=Trino
interface=trino
options='{"url": "http://trino:8080"}'
