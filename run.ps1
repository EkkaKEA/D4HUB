# Start the D4 Hub demo stack.
docker compose up -d --build
docker compose ps
Write-Host ""
Write-Host "Grafana:   http://localhost:3000  (dashboard: D4 Hub - Plant Overview)"
Write-Host "MQTT:      localhost:1883  (topic root: plant/#)"
Write-Host "OPC UA:    plc_a=4841  plc_b=4842  plc_c=4843"
Write-Host "Postgres:  localhost:5432  (db/user: plant)"
