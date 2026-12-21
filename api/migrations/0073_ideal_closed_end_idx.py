from django.contrib.postgres.operations import AddIndexConcurrently
from django.db import migrations, models
from django.db.models.functions import Trim, Upper


class Migration(migrations.Migration):
    atomic = False

    dependencies = [
        ("api", "0072_idealtimesegmentreason_one_open_ideal_per_machine"),
    ]

    operations = [
        AddIndexConcurrently(
            model_name="idealtimesegmentreason",
            index=models.Index(
                Trim("plant_location"),
                Upper(Trim("ideal_mode")),
                "ideal_end_at",
                condition=models.Q(
                    ideal_end_at__isnull=False,
                    ideal_time__isnull=False,
                ),
                name="ideal_closed_end_idx",
            ),
        ),
    ]
