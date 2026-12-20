-- Run against the source database, including existing volumes.
\getenv loader LOADER_USER
\getenv password LOADER_PASSWORD
\getenv rental_password RENTAL_APP_PASSWORD

SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'loader', :'password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'loader') \gexec

SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), :'loader') \gexec
SELECT 'CREATE ROLE rental_app NOLOGIN'
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'rental_app') \gexec
SELECT format('CREATE ROLE app_user LOGIN PASSWORD %L IN ROLE rental_app', :'rental_password')
WHERE nullif(:'rental_password', '') IS NOT NULL
  AND NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'app_user') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO rental_app', current_database()) \gexec
