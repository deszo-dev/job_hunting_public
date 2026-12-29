CREATE ROLE sources LOGIN PASSWORD 'sources_test_pass';
CREATE DATABASE sources_test OWNER sources;
REVOKE ALL ON DATABASE sources_test FROM PUBLIC;

CREATE ROLE operations LOGIN PASSWORD 'operations_test_pass';
CREATE DATABASE operations_test OWNER operations;
REVOKE ALL ON DATABASE operations_test FROM PUBLIC;
