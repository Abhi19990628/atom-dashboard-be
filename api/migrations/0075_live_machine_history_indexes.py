from django.db import migrations


class Migration(migrations.Migration):
    # Build online because the MQTT writers continuously append live rows.
    atomic = False

    dependencies = [
        ("api", "0074_live_dashboard_timestamp_indexes"),
    ]

    operations = [
        migrations.RunSQL(
            sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS plant1_machine_ts_idx "
            'ON live_data.plant1_data (machine_no, "timestamp")',
            reverse_sql=(
                "DROP INDEX CONCURRENTLY IF EXISTS live_data.plant1_machine_ts_idx"
            ),
        ),
        migrations.RunSQL(
            sql="CREATE INDEX CONCURRENTLY IF NOT EXISTS plant2_machine_ts_idx "
            'ON live_data.plant2_data (machine_no, "timestamp")',
            reverse_sql=(
                "DROP INDEX CONCURRENTLY IF EXISTS live_data.plant2_machine_ts_idx"
            ),
        ),
    ]
