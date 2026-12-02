CREATE ROLE :"debezium_user" WITH LOGIN PASSWORD :'debezium_password' REPLICATION;
GRANT CONNECT ON DATABASE :"debezium_db" TO :"debezium_user";
GRANT USAGE ON SCHEMA public TO :"debezium_user";
