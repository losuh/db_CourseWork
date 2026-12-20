-- psql reads these values from the PostgreSQL container environment.
\getenv meta_db AIRFLOW_DB
\getenv meta_user AIRFLOW_DB_USER
\getenv meta_password AIRFLOW_DB_PASSWORD
\getenv source_db SOURCE_DB
\getenv source_user SOURCE_USER
\getenv source_password SOURCE_PASSWORD

CREATE ROLE :"meta_user" LOGIN PASSWORD :'meta_password';
CREATE ROLE :"source_user" LOGIN PASSWORD :'source_password';
CREATE DATABASE :"meta_db" OWNER :"meta_user";
CREATE DATABASE :"source_db" OWNER :"source_user";
REVOKE CONNECT ON DATABASE :"meta_db" FROM PUBLIC;
REVOKE CONNECT ON DATABASE :"source_db" FROM PUBLIC;
