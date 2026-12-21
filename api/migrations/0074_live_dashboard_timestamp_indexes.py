from django.db import migrations


class Migration(migrations.Migration):
    # These indexes are built while MQTT keeps writing to the live tables.
    atomic = False

    dependencies = [
        ("api", "0073_ideal_closed_end_idx"),
    ]

    operations = [
        migrations.RunSQL(
            sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS plant1_live_ts_idx "
            'ON live_data.plant1_data ("timestamp")',
            reverse_sql="DROP INDEX CONCURRENTLY IF EXISTS live_data.plant1_live_ts_idx",
        ),
        migrations.RunSQL(
            sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS plant2_live_ts_idx "
            'ON live_data.plant2_data ("timestamp")',
            reverse_sql="DROP INDEX CONCURRENTLY IF EXISTS live_data.plant2_live_ts_idx",
        ),
        migrations.RunSQL(
            sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS machine_event_on_plant_ts_idx "
            'ON live_data."Machine_Event_Logs" (plant_no, "timestamp") '
            "WHERE UPPER(BTRIM(event_type)) = 'ON'",
            reverse_sql=(
                "DROP INDEX CONCURRENTLY IF EXISTS "
                "live_data.machine_event_on_plant_ts_idx"
            ),
        ),
    ]
