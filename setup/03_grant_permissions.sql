-- Grants USE + SELECT + MODIFY on the Zerobus bronze table to the demo service principal.
-- Replace <ZB_SP_APPLICATION_ID> with the applicationId printed by 02_create_service_principal.sh
-- (also stored as ZB_CLIENT_ID in the generated .env).

GRANT USE CATALOG ON CATALOG zerobus_demo TO `<ZB_SP_APPLICATION_ID>`;
GRANT USE SCHEMA  ON SCHEMA  zerobus_demo.iot TO `<ZB_SP_APPLICATION_ID>`;
GRANT SELECT, MODIFY ON TABLE zerobus_demo.iot.sensor_readings TO `<ZB_SP_APPLICATION_ID>`;
