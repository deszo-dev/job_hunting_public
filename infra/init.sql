\getenv operations OPERATIONS_PASSWORD
\getenv sources SOURCES_PASSWORD
\getenv originals ORIGINALS_PASSWORD
\getenv telegram TELEGRAM_PASSWORD

REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC;

CREATE ROLE operations LOGIN PASSWORD :'operations';
CREATE DATABASE operations OWNER operations;
REVOKE ALL ON DATABASE operations FROM PUBLIC;

CREATE ROLE sources LOGIN PASSWORD :'sources';
CREATE DATABASE sources OWNER sources;
REVOKE ALL ON DATABASE sources FROM PUBLIC;

CREATE ROLE originals LOGIN PASSWORD :'originals';
CREATE DATABASE originals OWNER originals;
REVOKE ALL ON DATABASE originals FROM PUBLIC;

CREATE ROLE telegram LOGIN PASSWORD :'telegram';
CREATE DATABASE telegram OWNER telegram;
REVOKE ALL ON DATABASE telegram FROM PUBLIC;
