from rest_framework.decorators import api_view, permission_classes
from rest_framework.permissions import IsAuthenticated
from rest_framework.response import Response
from django.db import transaction
from django.utils import timezone
from django.db.models import Q
from django.db import connection
from .models import (
    MachineHistoryCard,
    OperatorAssignment,
    IdleReport,
    IdealTimeSegmentReason,
)
from datetime import datetime, timedelta, time as dt_time

# from apps.mqtt.mqtt_client import PLANT1_TOPICS, PLANT2_TOPICS
from django.views.decorators.cache import cache_control, never_cache
from apps.machines.machine_map import COUNT52_GROUP
from apps.machines.machine_state import MACHINE_STATE
from .models import Plant2HourlyIdletime
from apps.mqtt.simple_plant2 import EXACT_REQUIREMENT_STATE
from .models import Operator, OperatorAssignment

# from apps.data_storage.hourly_idle_tracker import HOURLY_IDLE_TRACKERER
from rest_framework.views import APIView
from rest_framework import status
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_http_methods
from channels.layers import get_channel_layer
from asgiref.sync import async_to_sync
import pytz
import calendar
import traceback
from django.shortcuts import get_object_or_404

from rest_framework_simplejwt.serializers import TokenObtainPairSerializer
from rest_framework_simplejwt.views import TokenObtainPairView
from django.db import connections


@api_view(["GET"])
def get_dashboard_data(request):
    """Get dashboard data with filters: date, shift, plant selection"""
    try:
        # Get query parameters
        selected_date = request.GET.get("date", None)
        selected_shift = request.GET.get("shift", None)
        selected_plant = request.GET.get("plant", "plant1_data")  # Default plant1_data

        # Default to today if no date provided
        if not selected_date:
            selected_date = datetime.now().strftime("%Y-%m-%d")

        with connection.cursor() as cursor:
            # Build dynamic query based on plant selection
            plant_table = selected_plant  # plant1_data, plant2_data, or plc_data

            base_query = f"""
                SELECT DISTINCT machine_no
                FROM {plant_table}
                WHERE DATE(timestamp) = %s
            """

            params = [selected_date]

            # Add shift filter if provided
            if selected_shift:
                base_query += " AND shift = %s"
                params.append(selected_shift)

            base_query += " ORDER BY machine_no"

            cursor.execute(base_query, params)
            active_machines = [row[0] for row in cursor.fetchall()]

            # Get total distinct machine count
            count_query = f"""
                SELECT COUNT(DISTINCT machine_no) as total_machines
                FROM {plant_table}
                WHERE DATE(timestamp) = %s
            """
            count_params = [selected_date]

            if selected_shift:
                count_query += " AND shift = %s"
                count_params.append(selected_shift)

            cursor.execute(count_query, count_params)
            total_machines = cursor.fetchone()[0] or 0
            running_machines = len(active_machines)

            # Get machine details for each active machine
            machine_details = []
            total_production = 0
            efficiency_sum = 0

            for machine_no in active_machines:
                detail_query = f"""
                    SELECT 
                        machine_no,
                        MAX(cumulative_count) as production,
                        AVG(CASE WHEN idle_time = 0 THEN 100 ELSE 0 END) as efficiency,
                        MAX(timestamp) as last_update,
                        shift
                    FROM {plant_table}
                    WHERE machine_no = %s 
                    AND DATE(timestamp) = %s
                """
                detail_params = [machine_no, selected_date]

                if selected_shift:
                    detail_query += " AND shift = %s"
                    detail_params.append(selected_shift)

                detail_query += (
                    " GROUP BY machine_no, shift ORDER BY last_update DESC LIMIT 1"
                )

                cursor.execute(detail_query, detail_params)
                result = cursor.fetchone()

                if result:
                    machine_no, production, efficiency, last_update, shift = result

                    # Determine status based on idle_time
                    status_query = f"""
                        SELECT 
                            CASE 
                                WHEN AVG(idle_time) = 0 THEN 'Running'
                                WHEN AVG(idle_time) > 0 THEN 'Idle'
                                ELSE 'Maintenance'
                            END as status
                        FROM {plant_table}
                        WHERE machine_no = %s 
                        AND DATE(timestamp) = %s
                    """
                    status_params = [machine_no, selected_date]

                    if selected_shift:
                        status_query += " AND shift = %s"
                        status_params.append(selected_shift)

                    cursor.execute(status_query, status_params)
                    status_result = cursor.fetchone()
                    status = status_result[0] if status_result else "Unknown"

                    machine_details.append(
                        {
                            "id": machine_no,
                            "name": f"Machine {machine_no}",
                            "status": status,
                            "efficiency": round(efficiency or 0),
                            "production": production or 0,
                            "last_update": (
                                str(last_update)[:19] if last_update else "N/A"
                            ),
                            "shift": shift or "A",
                        }
                    )

                    total_production += production or 0
                    efficiency_sum += efficiency or 0

            # Calculate average efficiency
            avg_efficiency = (
                round(efficiency_sum / len(active_machines)) if active_machines else 0
            )

            return Response(
                {
                    "success": True,
                    "dashboard_data": {
                        "total_machines": total_machines,
                        "running_machines": running_machines,
                        "avg_efficiency": avg_efficiency,
                        "total_production": total_production,
                        "active_machines": active_machines,
                        "machine_details": machine_details,
                        "selected_date": selected_date,
                        "selected_shift": selected_shift or "All",
                        "selected_plant": selected_plant,
                        "last_updated": f"Data for {selected_date}",
                    },
                }
            )

    except Exception as e:
        return Response(
            {"success": False, "message": f"Error fetching dashboard data: {str(e)}"},
            status=400,
        )


@api_view(["GET"])
def get_available_dates(request):
    """Get available dates from selected plant table"""
    try:
        selected_plant = request.GET.get("plant", "plant1_data")

        with connection.cursor() as cursor:
            cursor.execute(f"""
                SELECT DISTINCT DATE(timestamp) as available_date
                FROM {selected_plant}
                WHERE timestamp >= CURRENT_DATE - INTERVAL '30 days'
                ORDER BY available_date DESC
                LIMIT 30
            """)

            dates = [row[0].strftime("%Y-%m-%d") for row in cursor.fetchall()]

            return Response({"success": True, "available_dates": dates})

    except Exception as e:
        return Response(
            {"success": False, "message": f"Error fetching dates: {str(e)}"}, status=400
        )


@api_view(["POST"])
def create_assignment(request):
    """AssignMachine.js se data receive karne ke liye"""
    try:
        data = request.data

        assignment = OperatorAssignment.objects.create(
            machine_no=data["machine_no"],
            operator_name=data["operator_name"],
            shift=data["shift"],
            start_time=data["start_time"],
        )

        return Response(
            {
                "success": True,
                "message": "Assignment saved successfully!",
                "assignment_id": assignment.id,
            }
        )
    except Exception as e:
        return Response({"success": False, "message": f"Error: {str(e)}"}, status=400)


@api_view(["GET"])
def get_auto_fill_data(request, machine_no):
    """
    Plant 1 + Plant 2 common auto-fill API.

    Example:
    /api/machines/3/auto-fill/?plant=2
    """

    try:

        # =========================================================
        # 1. PLANT DETECTION
        # =========================================================

        plant_value = str(request.GET.get("plant", "1")).strip().lower()

        if plant_value in [
            "2",
            "plant2",
            "plant_2",
            "plant 2",
        ]:

            plant_key = "plant_2"

            table_name = '"live_data"."plant2_data"'

            plant_no = 2

        elif plant_value in [
            "1",
            "plant1",
            "plant_1",
            "plant 1",
        ]:

            plant_key = "plant_1"

            table_name = '"live_data"."plant1_data"'

            plant_no = 1

        else:

            return Response(
                {
                    "success": False,
                    "message": "Invalid plant value.",
                },
                status=400,
            )

        # =========================================================
        # 2. OPERATOR AUTO FILL
        # =========================================================

        latest_assignment = (
            OperatorAssignment.objects.filter(
                machine_no=str(machine_no),
                plant=plant_key,
            )
            .order_by("-start_time", "-id")
            .first()
        )

        operator_name = (
            latest_assignment.operator_name if latest_assignment else "Auto Operator"
        )

        if latest_assignment is None:
            latest_assignment = (
                OperatorAssignment.objects.filter(
                    machine_no=str(machine_no),
                    plant=plant_key,
                )
                .order_by("-start_time", "-id")
                .first()
            )
        # =========================================================
        # 3. TOOL AUTO FILL
        # =========================================================

        tool_id = "Unknown Tool"

        with connection.cursor() as cursor:

            query = f"""
                SELECT tool_id
                FROM {table_name}
                WHERE TRIM(machine_no::text) = %s
                  AND tool_id IS NOT NULL
                ORDER BY timestamp DESC
                LIMIT 1
            """

            cursor.execute(
                query,
                [str(machine_no)],
            )

            result = cursor.fetchone()

            if result and result[0] is not None:

                tool_id = str(result[0]).strip()

        # =========================================================
        # 4. SUCCESS
        # =========================================================

        return Response(
            {
                "success": True,
                "plant": plant_no,
                "machine_no": machine_no,
                "operator_name": operator_name,
                "tool_id": tool_id,
            }
        )

    except Exception as e:

        import traceback

        traceback.print_exc()

        print(
            f"❌ AUTO FILL ERROR | " f"Machine={machine_no} | " f"Error={e}",
            flush=True,
        )

        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=400,
        )


@api_view(["POST"])
def create_idle_report(request):
    """IdleCase.js se data receive karne ke liye"""
    try:
        data = request.data

        report = IdleReport.objects.create(
            machine_no=data["machine_no"],
            operator_name=data["operator_name"],
            tool_id=data["tool_name"],
            reason=data["reason"],
        )

        return Response(
            {
                "success": True,
                "message": "Idle report saved successfully!",
                "report_id": report.id,
            }
        )
    except Exception as e:
        return Response({"success": False, "message": f"Error: {str(e)}"}, status=400)


@never_cache
@api_view(["GET"])
def get_pending_ideal_reports(request):
    """
    Common pending Ideal Report API for Plant 1 + Plant 2.

    Handles:
    - separate Ideal events independently
    - same-machine multiple events
    - HOUR_CHANGE pieces as one logical Ideal event
    """

    try:
        ist = pytz.timezone("Asia/Kolkata")

        def db_ist_iso(dt):
            if not dt:
                return None

            # PostgreSQL timestamptz / Django aware datetime
            if dt.tzinfo is not None:
                dt = dt.astimezone(ist)

            # Safety only if some old value comes as naive
            else:
                dt = ist.localize(dt)

            return dt.isoformat()

        # --------------------------------------------------
        # 1. Plant validation
        # --------------------------------------------------

        plant = str(request.GET.get("plant", "")).strip().lower()

        plant_map = {
            "1": "Plant 1",
            "plant1": "Plant 1",
            "plant_1": "Plant 1",
            "plant 1": "Plant 1",
            "2": "Plant 2",
            "plant2": "Plant 2",
            "plant_2": "Plant 2",
            "plant 2": "Plant 2",
        }

        plant_location = plant_map.get(plant)

        if not plant_location:
            return Response(
                {
                    "success": False,
                    "message": ("Valid plant is required. " "Use plant=1 or plant=2."),
                },
                status=400,
            )

        # --------------------------------------------------
        # 2. Base DB query
        # --------------------------------------------------

        machine_no = request.GET.get("machine_no")

        pending_events = IdealTimeSegmentReason.objects.filter(
            plant_location=plant_location,
            report_status="PENDING",
        ).filter(
            Q(
                ideal_mode="ONLINE",
                ideal_time__gte=180,
            )
            | Q(
                ideal_mode="OFFLINE",
                ideal_time__gt=0,
            )
        )

        if machine_no:
            try:
                machine_no = int(machine_no)

            except (TypeError, ValueError):
                return Response(
                    {
                        "success": False,
                        "message": "machine_no must be a valid number.",
                    },
                    status=400,
                )

            pending_events = pending_events.filter(machine_no=machine_no)

        pending_events = list(
            pending_events.only(
                "id",
                "plant_location",
                "machine_no",
                "ideal_mode",
                "ideal_start_at",
                "ideal_end_at",
                "ideal_time",
                "closed_by",
                "reason",
                "specific_reason",
                "remark",
                "shift",
                "report_status",
            ).order_by(
                "machine_no",
                "ideal_mode",
                "ideal_start_at",
                "id",
            )
        )

        # --------------------------------------------------
        # 3. Build logical Ideal events
        #
        # Example:
        #
        # 13:33 -> 14:00 HOUR_CHANGE
        # 14:00 -> 14:09 COUNT_RESUME
        #
        # becomes ONE report/event.
        # --------------------------------------------------

        grouped_events = []
        current_group = None

        def finish_group(group):
            if not group:
                return

            # HOUR_CHANGE means the physical Ideal event
            # is still continuing.
            #
            # Do NOT show it to user until we get the
            # real closing piece.
            if group["closed_by"] == "HOUR_CHANGE":
                return

            grouped_events.append(group)

        for event in pending_events:

            if current_group is None:
                current_group = {
                    "event_id": event.id,
                    # All physical DB rows belonging
                    # to this one logical Ideal event.
                    "segment_ids": [event.id],
                    "plant_location": event.plant_location,
                    "machine_no": event.machine_no,
                    "ideal_mode": event.ideal_mode,
                    "ideal_start_at": event.ideal_start_at,
                    "ideal_end_at": event.ideal_end_at,
                    "duration_seconds": event.ideal_time,
                    "closed_by": event.closed_by,
                    "reason": event.reason,
                    "specific_reason": event.specific_reason,
                    "remark": event.remark or "",
                    "shift": event.shift,
                    "report_status": event.report_status,
                }

                continue

            # --------------------------------------------------
            # SAME physical Ideal incident?
            #
            # Previous segment must:
            # - belong to same machine
            # - same plant
            # - same ONLINE/OFFLINE mode
            # - end exactly where next starts
            # - have been split only because hour changed
            # --------------------------------------------------

            can_merge = (
                current_group["plant_location"] == event.plant_location
                and current_group["machine_no"] == event.machine_no
                and current_group["ideal_mode"] == event.ideal_mode
                and current_group["ideal_end_at"] == event.ideal_start_at
                and current_group["closed_by"] == "HOUR_CHANGE"
            )

            if can_merge:

                current_group["segment_ids"].append(event.id)

                current_group["ideal_end_at"] = event.ideal_end_at

                current_group["duration_seconds"] += event.ideal_time

                # Last segment tells us how actual
                # Ideal incident finally ended.
                current_group["closed_by"] = event.closed_by

                current_group["reason"] = event.reason

                current_group["specific_reason"] = event.specific_reason

                current_group["remark"] = event.remark or ""

            else:

                finish_group(current_group)

                current_group = {
                    "event_id": event.id,
                    "segment_ids": [event.id],
                    "plant_location": event.plant_location,
                    "machine_no": event.machine_no,
                    "ideal_mode": event.ideal_mode,
                    "ideal_start_at": event.ideal_start_at,
                    "ideal_end_at": event.ideal_end_at,
                    "duration_seconds": event.ideal_time,
                    "closed_by": event.closed_by,
                    "reason": event.reason,
                    "specific_reason": event.specific_reason,
                    "remark": event.remark or "",
                    "shift": event.shift,
                    "report_status": event.report_status,
                }

        finish_group(current_group)

        # --------------------------------------------------
        # 4. API response
        # --------------------------------------------------

        reports = []

        for event in grouped_events:

            reports.append(
                {
                    # Canonical logical event ID
                    "event_id": event["event_id"],
                    # Important for debugging/testing
                    "segment_ids": event["segment_ids"],
                    "segment_count": len(event["segment_ids"]),
                    "plant_location": (event["plant_location"]),
                    "machine_no": event["machine_no"],
                    "ideal_mode": event["ideal_mode"],
                    "ideal_start_at": db_ist_iso(event["ideal_start_at"]),
                    "ideal_end_at": db_ist_iso(event["ideal_end_at"]),
                    "duration_seconds": (event["duration_seconds"]),
                    "duration_minutes": round(
                        event["duration_seconds"] / 60,
                        2,
                    ),
                    "closed_by": event["closed_by"],
                    "reason": event["reason"],
                    "specific_reason": (event["specific_reason"]),
                    "remark": event["remark"],
                    "shift": event["shift"],
                    "report_status": (event["report_status"]),
                }
            )

        return Response(
            {
                "success": True,
                "plant": plant_location,
                "count": len(reports),
                "pending_reports": reports,
            },
            status=200,
        )

    except Exception as e:

        print(f"❌ Pending Ideal Reports API Error: {e}")

        traceback.print_exc()

        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=500,
        )


@api_view(["POST"])
@permission_classes([IsAuthenticated])
def submit_ideal_report(request, event_id):
    """
    Submit one logical Ideal event.

    Handles:
    - Plant 1 + Plant 2
    - duplicate protection
    - concurrent submissions
    - HOUR_CHANGE split segments
    - one IdleReport per logical Ideal event
    """

    try:
        data = request.data
        submission_source = str(data.get("submission_source") or "").strip().upper()
        plant_no = str(data.get("plant_no", "")).strip()

        machine_no = str(data.get("machine_no", "")).strip()

        operator_name = str(data.get("operator_name", "")).strip()

        tool_name = str(data.get("tool_name", "")).strip()

        # ==================================================
        # NEW PLANT-LIVE STYLE REASON DATA
        # ==================================================

        reason_category = str(data.get("reason_category", "")).strip()

        specific_reason = str(data.get("specific_reason", "")).strip()

        remark = str(data.get("remark", "")).strip()

        # Notification identity
        notification_id = data.get("notification_id")

        notification_ideal_mode = str(data.get("ideal_mode") or "").strip().upper()
        # ==================================================
        # 1. Validate incoming form
        # ==================================================

        if not operator_name:
            return Response(
                {
                    "success": False,
                    "message": "operator_name is required.",
                },
                status=400,
            )

        if not tool_name:
            return Response(
                {
                    "success": False,
                    "message": "tool_name is required.",
                },
                status=400,
            )

        # ==================================================
        # VALIDATE NEW REASON FORM
        # ==================================================

        if not reason_category:

            return Response(
                {
                    "success": False,
                    "message": "Reason category is required.",
                },
                status=400,
            )

        if not specific_reason:

            return Response(
                {
                    "success": False,
                    "message": "Specific reason is required.",
                },
                status=400,
            )

        # Other selected -> remark compulsory
        if specific_reason == "Other" and not remark:

            return Response(
                {
                    "success": False,
                    "message": ("Remark is required when " "'Other' is selected."),
                },
                status=400,
            )

        # ==================================================
        # 2. Find requested segment first
        # ==================================================

        try:
            seed_event = IdealTimeSegmentReason.objects.get(pk=event_id)

        except IdealTimeSegmentReason.DoesNotExist:
            return Response(
                {
                    "success": False,
                    "message": f"Ideal event {event_id} not found.",
                },
                status=404,
            )

        # ==================================================
        # 3. Find FIRST segment of same logical event
        #
        # Example:
        #
        # 1048: 13:33 -> 14:00 HOUR_CHANGE
        # 1099: 14:00 -> 14:09 COUNT_RESUME
        #
        # If API receives 1099 directly,
        # we still resolve it back to 1048.
        # ==================================================

        first_segment = seed_event

        while True:

            previous_segment = (
                IdealTimeSegmentReason.objects.filter(
                    plant_location=first_segment.plant_location,
                    machine_no=first_segment.machine_no,
                    ideal_mode=first_segment.ideal_mode,
                    ideal_end_at=first_segment.ideal_start_at,
                    closed_by="HOUR_CHANGE",
                )
                .exclude(pk=first_segment.pk)
                .order_by(
                    "-ideal_start_at",
                    "-id",
                )
                .first()
            )

            if not previous_segment:
                break

            first_segment = previous_segment

        # ==================================================
        # 4. Build entire logical event forward
        logical_segments = [first_segment]

        current_segment = first_segment

        # ==================================================
        # HOUR_CHANGE RACE-SAFE FORWARD CHAIN
        #
        # Normal case:
        #     next segment already exists -> no waiting.
        #
        # Hour-boundary case:
        #     previous segment may become HOUR_CHANGE a few
        #     moments before its continuation OPEN row is
        #     created.
        #
        # Wait only in that rare case.
        # ==================================================

        import time

        hour_change_retry_count = 0
        MAX_HOUR_CHANGE_RETRIES = 12
        HOUR_CHANGE_RETRY_DELAY = 0.5

        while current_segment.closed_by == "HOUR_CHANGE":

            expected_start = current_segment.ideal_end_at

            # ==================================================

            next_segment = (
                IdealTimeSegmentReason.objects.filter(
                    plant_location=current_segment.plant_location,
                    machine_no=current_segment.machine_no,
                    ideal_mode=current_segment.ideal_mode,
                    ideal_start_at=expected_start,
                )
                .exclude(pk=current_segment.pk)
                .order_by("-id")
                .first()
            )

            # ==================================================
            # 2. LEGACY TIMESTAMP SAFETY
            #
            # Some old hourly pieces may differ by 1-2 seconds.
            #
            # Example:
            # old end   = 10:00:00
            # next start= 10:00:01
            #
            # This is still the SAME physical Ideal event.
            # ==================================================

            if next_segment is None and expected_start is not None:

                tolerance = timedelta(seconds=2)

                next_segment = (
                    IdealTimeSegmentReason.objects.filter(
                        plant_location=current_segment.plant_location,
                        machine_no=current_segment.machine_no,
                        ideal_mode=current_segment.ideal_mode,
                        ideal_start_at__gte=(expected_start - tolerance),
                        ideal_start_at__lte=(expected_start + tolerance),
                    )
                    .exclude(pk=current_segment.pk)
                    .order_by("-id")
                    .first()
                )

                if next_segment is not None:

                    print(
                        f"🔗 HOUR_CHANGE CONTINUATION RECOVERED | "
                        f"{current_segment.plant_location} | "
                        f"M{current_segment.machine_no} | "
                        f"FromID={current_segment.id} | "
                        f"NextID={next_segment.id} | "
                        f"Expected={expected_start} | "
                        f"Actual={next_segment.ideal_start_at}",
                        flush=True,
                    )

            # --------------------------------------------------
            # Hour boundary race:
            #
            # Old row has already become HOUR_CHANGE,
            # but continuation OPEN row may take a few moments
            # to appear.
            #
            # Do NOT immediately fail the form submission.
            # --------------------------------------------------

            if not next_segment:

                if hour_change_retry_count < MAX_HOUR_CHANGE_RETRIES:

                    hour_change_retry_count += 1

                    print(
                        f"⏳ HOUR_CHANGE CONTINUATION WAIT | "
                        f"{current_segment.plant_location} | "
                        f"M{current_segment.machine_no} | "
                        f"IdealID={current_segment.id} | "
                        f"Retry={hour_change_retry_count}/"
                        f"{MAX_HOUR_CHANGE_RETRIES}",
                        flush=True,
                    )

                    time.sleep(HOUR_CHANGE_RETRY_DELAY)

                    continue

                # After maximum retry, preserve your existing
                print(
                    f"❌ HOUR_CHANGE CHAIN STOP | "
                    f"RequestedEvent={event_id} | "
                    f"{current_segment.plant_location} | "
                    f"M{current_segment.machine_no} | "
                    f"Mode={current_segment.ideal_mode} | "
                    f"LastID={current_segment.id} | "
                    f"ExpectedNextStart={current_segment.ideal_end_at} | "
                    f"Source={submission_source}",
                    flush=True,
                )

                break

            # Continuation found.
            hour_change_retry_count = 0

            logical_segments.append(next_segment)

            current_segment = next_segment

        segment_ids = [segment.id for segment in logical_segments]

        canonical_event_id = logical_segments[0].id

        # ==================================================
        # 5. If last row is HOUR_CHANGE,
        # event is still not finally closed.
        # ==================================================

        last_segment = logical_segments[-1]

        # ==================================================
        # EVENT MUST BE PHYSICALLY CLOSED BEFORE SUBMISSION
        #
        # New architecture:
        #   OPEN event -> ideal_end_at = NULL
        #
        # Legacy compatibility:
        #   HOUR_CHANGE -> physical event still continuing
        # ==================================================

        # ==================================================
        # CURRENT / CLOSED EVENT SUBMISSION RULE
        # ==================================================

        is_open_event = (
            last_segment.ideal_end_at is None or last_segment.ideal_time is None
        )

        # Legacy HOUR_CHANGE incomplete event is never allowed.
        if last_segment.closed_by == "HOUR_CHANGE":
            return Response(
                {
                    "success": False,
                    "message": (
                        "This Ideal event is still continuing "
                        "through a legacy hour-change segment."
                    ),
                    "event_id": canonical_event_id,
                    "segment_ids": segment_ids,
                },
                status=409,
            )

        # ==================================================
        # OPEN EVENT
        #
        # Allowed ONLY when:
        # - current Plant dashboard, OR
        # - exact current notification
        #
        # Normal IdleCase manual submission still requires
        # a closed event.
        # ==================================================

        if is_open_event:

            if submission_source not in {
                "PLANT_DASHBOARD",
                "IDLE_NOTIFICATION",
            }:
                return Response(
                    {
                        "success": False,
                        "message": (
                            "This Ideal event is still continuing. "
                            "Current events can only be submitted "
                            "from the Plant dashboard or its exact notification."
                        ),
                        "event_id": canonical_event_id,
                    },
                    status=409,
                )

            from api.models import Notification

            # Current physical event must have its exact
            # still-open notification.
            active_notification_exists = Notification.objects.filter(
                pk=canonical_event_id,
                ideal_event_id=canonical_event_id,
            ).exists()

            if not active_notification_exists:
                return Response(
                    {
                        "success": False,
                        "message": (
                            "Current active notification was not found "
                            "for this Ideal event."
                        ),
                        "event_id": canonical_event_id,
                    },
                    status=409,
                )
        # ==================================================
        # 6. ATOMIC TRANSACTION + deterministic row locking
        # ==================================================

        with transaction.atomic():

            # Lock every physical segment belonging to
            # this logical event.
            #
            # order_by("id") gives consistent lock order
            # and reduces deadlock risk.
            locked_segments = list(
                IdealTimeSegmentReason.objects.select_for_update()
                .filter(id__in=segment_ids)
                .order_by("id")
            )

            if len(locked_segments) != len(segment_ids):
                return Response(
                    {
                        "success": False,
                        "message": (
                            "One or more Ideal event segments " "could not be found."
                        ),
                    },
                    status=409,
                )

            # ==============================================
            # 7. Protect LEGACY
            # ==============================================

            if any(segment.report_status == "LEGACY" for segment in locked_segments):
                return Response(
                    {
                        "success": False,
                        "message": ("Legacy Ideal event cannot be submitted."),
                        "event_id": canonical_event_id,
                    },
                    status=400,
                )

            # ==============================================
            # 8. Duplicate/concurrent protection
            # ==============================================

            already_submitted = next(
                (
                    segment
                    for segment in locked_segments
                    if segment.report_status == "SUBMITTED"
                ),
                None,
            )

            if already_submitted:

                return Response(
                    {
                        "success": False,
                        "message": ("This Ideal report has already " "been submitted."),
                        "event_id": canonical_event_id,
                        "segment_ids": segment_ids,
                        "report_status": "SUBMITTED",
                        "submitted_by": (already_submitted.submitted_by),
                        "submitted_at": (
                            already_submitted.submitted_at.isoformat()
                            if already_submitted.submitted_at
                            else None
                        ),
                    },
                    status=409,
                )

            # ==============================================
            # 9. Plant validation
            # ==============================================

            canonical_segment = logical_segments[0]

            expected_plant_no = (
                "1" if canonical_segment.plant_location == "Plant 1" else "2"
            )

            normalized_plant_no = (
                plant_no.lower().replace("plant", "").replace("_", "").replace(" ", "")
            )

            if normalized_plant_no not in ("1", "2"):
                return Response(
                    {
                        "success": False,
                        "message": "Valid plant_no is required.",
                    },
                    status=400,
                )

            if normalized_plant_no != expected_plant_no:
                return Response(
                    {
                        "success": False,
                        "message": (
                            f"Event {canonical_event_id} belongs "
                            f"to {canonical_segment.plant_location}."
                        ),
                    },
                    status=400,
                )

            # ==============================================
            # 10. Machine validation
            # ==============================================

            if machine_no != str(canonical_segment.machine_no):
                return Response(
                    {
                        "success": False,
                        "message": (
                            f"Event {canonical_event_id} belongs "
                            f"to Machine "
                            f"{canonical_segment.machine_no}."
                        ),
                    },
                    status=400,
                )

            # ==============================================

            legacy_reason_map = {
                "Tool Breakdown": "TOOL_BD",
                "Machine Breakdown": "MC_BD",
                "Material Shortage": "NO_MATERIAL",
            }

            legacy_reason = legacy_reason_map.get(
                reason_category,
                "OTHER",
            )

            idle_report = IdleReport.objects.create(
                plant=f"plant_{expected_plant_no}",
                machine_no=str(canonical_segment.machine_no),
                operator_name=operator_name,
                tool_id=tool_name,
                reason=legacy_reason,
            )
            # ==============================================
            # 12. Submitted by
            # ==============================================

            if (
                hasattr(request, "user")
                and request.user
                and request.user.is_authenticated
            ):
                submitted_by = request.user.username

            else:
                submitted_by = operator_name

            submitted_at = timezone.now()

            # ==============================================
            # 13. Mark ALL segments submitted together
            # ==============================================

            updated_count = IdealTimeSegmentReason.objects.filter(
                id__in=segment_ids,
                report_status="PENDING",
            ).update(
                reason=reason_category,
                specific_reason=specific_reason,
                remark=remark,
                report_status="SUBMITTED",
                submitted_by=submitted_by,
                submitted_at=submitted_at,
            )

            # ==================================================
            # 14. SAVE FORM SUBMITTER IN ONE NOTIFICATION
            #
            # ONE Ideal Event = ONE Notification
            # Notification.id = Ideal event ID
            #
            # user_id means:
            # jis authenticated person ne reason form submit kiya.
            #
            # Notification status field ki zaroorat nahi.
            # Ideal.report_status is source of truth.
            # ==================================================

            from api.models import Notification

            # ==================================================
            # FINAL NOTIFICATION UPDATE
            #
            # Runs ONLY when reason form is successfully submitted.
            #
            # Works for:
            # - Plant 1 Dashboard
            # - Plant 2 Dashboard
            # - Notification -> IdleCase
            # ==================================================

            # ==================================================
            # 1. CALCULATE IDLE / OFFLINE DURATION
            # ==================================================

            if last_segment.ideal_end_at is not None:

                # ----------------------------------------------
                # EVENT ALREADY CLOSED
                #
                # For old HOUR_CHANGE events there may be
                # multiple physical segments.
                # Add all duration together.
                # ----------------------------------------------

                total_seconds = sum(
                    int(segment.ideal_time or 0) for segment in logical_segments
                )

                # Safety fallback
                if total_seconds <= 0 and canonical_segment.ideal_start_at is not None:

                    total_seconds = max(
                        0,
                        int(
                            (
                                last_segment.ideal_end_at
                                - canonical_segment.ideal_start_at
                            ).total_seconds()
                        ),
                    )

            elif canonical_segment.ideal_start_at is not None:

                # ----------------------------------------------
                # CURRENT ACTIVE EVENT

                # ----------------------------------------------

                total_seconds = max(
                    0,
                    int(
                        (
                            submitted_at - canonical_segment.ideal_start_at
                        ).total_seconds()
                    ),
                )

            else:

                total_seconds = 0

            # ==================================================
            # 2. FORMAT DURATION
            # ==================================================

            hours = total_seconds // 3600

            minutes = (total_seconds % 3600) // 60

            seconds = total_seconds % 60

            if hours > 0:

                duration_text = f"{hours} hr " f"{minutes} min " f"{seconds} sec"

            elif minutes > 0:

                duration_text = f"{minutes} min " f"{seconds} sec"

            else:

                duration_text = f"{seconds} sec"

            # ==================================================
            # 3. MODE
            #
            # OFFLINE = machine signal lost/off
            # ONLINE Ideal = machine ON but no production = IDLE
            # ==================================================

            status_text = (
                "OFFLINE"
                if str(canonical_segment.ideal_mode or "").upper() == "OFFLINE"
                else "IDLE"
            )

            # ==================================================
            # 4. FINAL MESSAGE
            # ==================================================

            final_notification_message = (
                f"{canonical_segment.plant_location} "
                f"Machine "
                f"M-{int(canonical_segment.machine_no):02d} "
                f"was {status_text} for "
                f"{duration_text}. "
                f"Reason submitted."
            )

            # ==================================================
            # 5. UPDATE EXACT NOTIFICATION
            #
            # SAME ID:
            # Notification ID == Ideal Event ID
            #
            # Form submission means:
            # user_id = submitter
            # is_read = TRUE
            # message = final summary
            # ==================================================

            updated_notifications = Notification.objects.filter(
                pk=canonical_event_id
            ).update(
                user_id=request.user.id,
                is_read=True,
                message=final_notification_message,
            )

            print(
                f"✅ FINAL NOTIFICATION UPDATED | "
                f"{canonical_segment.plant_location} | "
                f"M{canonical_segment.machine_no} | "
                f"IdealID={canonical_event_id} | "
                f"UserID={request.user.id} | "
                f"Read=True | "
                f"Duration={duration_text} | "
                f"Message={final_notification_message}",
                flush=True,
            )

            if updated_notifications:

                print(
                    f"✅ NOTIFICATION SUBMITTER SAVED | "
                    f"{canonical_segment.plant_location} | "
                    f"M{canonical_segment.machine_no} | "
                    f"IdealID={canonical_event_id} | "
                    f"NotificationID={canonical_event_id} | "
                    f"UserID={request.user.id} | "
                    f"Username={request.user.username}",
                    flush=True,
                )

            else:

                # Submission ko fail nahi karenge.
                # Ideal report DB me source of truth hai.
                print(
                    f"⚠️ NOTIFICATION ROW NOT FOUND | "
                    f"{canonical_segment.plant_location} | "
                    f"M{canonical_segment.machine_no} | "
                    f"IdealID={canonical_event_id}",
                    flush=True,
                )

                # Extra safety
            if updated_count != len(segment_ids):
                raise RuntimeError("Not all Ideal event segments " "were updated.")

        # ==================================================
        # 14. Success
        # ==================================================

        # ==================================================
        # 14. Notify all open browsers AFTER DB COMMIT
        # ==================================================

        try:
            channel_layer = get_channel_layer()

            if channel_layer:

                if expected_plant_no == "1":
                    group_name = "plant1_live_updates"
                else:
                    group_name = "plant2_live_updates"

                async_to_sync(channel_layer.group_send)(
                    group_name,
                    {
                        "type": "send_machine_update",
                        "message": {
                            "event_type": "ideal_report_updated",
                            "event_id": canonical_event_id,
                            "segment_ids": segment_ids,
                            "machine_no": canonical_segment.machine_no,
                            "plant": canonical_segment.plant_location,
                            "ideal_mode": canonical_segment.ideal_mode,
                            "report_status": "SUBMITTED",
                            "submitted_by": request.user.username,
                        },
                    },
                )

                print(
                    f"📡 IDEAL REPORT WS SENT | "
                    f"{canonical_segment.plant_location} | "
                    f"M{canonical_segment.machine_no} | "
                    f"Event {canonical_event_id}"
                )

        except Exception as ws_err:
            # Report is already safely committed in DB.
            # WebSocket failure must NOT undo successful submission.
            print(f"⚠️ Ideal Report WebSocket Error: {ws_err}")

        return Response(
            {
                "success": True,
                "message": ("Ideal report submitted successfully."),
                "event_id": canonical_event_id,
                "segment_ids": segment_ids,
                "segment_count": len(segment_ids),
                "report_id": idle_report.id,
                "plant": (canonical_segment.plant_location),
                "machine_no": (canonical_segment.machine_no),
                "reason_category": reason_category,
                "specific_reason": specific_reason,
                "remark": remark,
                "report_status": "SUBMITTED",
                "submitted_by": submitted_by,
                "submitted_at": (submitted_at.isoformat()),
                "notification_status": "SUBMITTED",
                "updated_notifications": updated_notifications,
            },
            status=200,
        )

    except Exception as e:

        print(f"❌ Ideal Report Submit Error: {e}")

        traceback.print_exc()

        return Response(
            {
                "success": False,
                "message": str(e),
            },
            status=500,
        )


@api_view(["GET"])
def get_assignment_idle_data(request):
    """Get both assignment and idle report data for dashboard display"""
    try:
        # Get recent operator assignments
        assignments = OperatorAssignment.objects.all().order_by("-created_at")[:10]
        assignment_data = []
        for assignment in assignments:
            assignment_data.append(
                {
                    "id": assignment.id,
                    "machine_no": assignment.machine_no,
                    "operator_name": assignment.operator_name,
                    "shift": assignment.shift,
                    "start_time": (
                        assignment.start_time.strftime("%Y-%m-%d %H:%M")
                        if assignment.start_time
                        else "N/A"
                    ),
                    "created_at": assignment.created_at.strftime("%Y-%m-%d %H:%M"),
                }
            )

        # Get recent idle reports
        idle_reports = IdleReport.objects.all().order_by("-created_at")[:10]
        idle_data = []
        for report in idle_reports:
            idle_data.append(
                {
                    "id": report.id,
                    "machine_no": report.machine_no,
                    "operator_name": report.operator_name,
                    "tool_id": (
                        report.tool_id[:20] + "..."
                        if len(report.tool_id) > 20
                        else report.tool_id
                    ),
                    "reason": (
                        report.get_reason_display()
                        if hasattr(report, "get_reason_display")
                        else report.reason
                    ),
                    "created_at": report.created_at.strftime("%Y-%m-%d %H:%M"),
                }
            )

        return Response(
            {"success": True, "assignments": assignment_data, "idle_reports": idle_data}
        )

    except Exception as e:
        return Response(
            {"success": False, "message": f"Error fetching table data: {str(e)}"},
            status=400,
        )


try:
    from backend.apps.mqtt.simple_plant2 import EXACT_REQUIREMENT_STATE
except ImportError:
    EXACT_REQUIREMENT_STATE = None


@never_cache
@api_view(["GET"])
def exact_plant2_data(request):
    """Get exact Plant 2 data as per user requirement"""
    try:
        # Get live machine data
        live_machines = MACHINE_STATE.summarize(plant_filter=2, stale_after_seconds=300)

        if EXACT_REQUIREMENT_STATE is None:
            # Fallback: return basic machine data
            return Response(
                {
                    "success": True,
                    "total_machines": len(live_machines),
                    "machines": [
                        {
                            **machine,
                            "current_hour_count": 0,
                            "last_hour_count": 0,
                            "cumulative_count": 0,
                            "shift": "A",
                        }
                        for machine in live_machines
                    ],
                }
            )

        # Enhance with exact requirement data
        enhanced_machines = []
        for machine in live_machines:
            machine_no = machine["machine_no"]

            # Get exact data
            exact_data = EXACT_REQUIREMENT_STATE.get_machine_data(machine_no)

            # Merge live data with exact data
            combined = {**machine, **exact_data}  # Live data  # Exact requirement data
            enhanced_machines.append(combined)

        return Response(
            {
                "success": True,
                "total_machines": len(enhanced_machines),
                "machines": enhanced_machines,
            }
        )
    except Exception as e:
        print(f"Error in exact_plant2_data: {e}")
        return Response(
            {"success": False, "error": str(e), "total_machines": 0, "machines": []}
        )


@never_cache
@cache_control(no_store=True, no_cache=True, must_revalidate=True, max_age=0)
@api_view(["GET"])
def live_machines(request):
    """
    GET /api/live-machines?plant=2&stale_after=120
    Returns plant-wise live machines with status.
    """
    plant_str = request.GET.get("plant", "2")
    try:
        plant_no = int(plant_str)
    except Exception:
        plant_no = 2

    try:
        stale = int(request.GET.get("stale_after", "120"))
    except Exception:
        stale = 120

    # Pull live records for this plant
    data = MACHINE_STATE.summarize(plant_filter=plant_no, stale_after_seconds=stale)
    # Sort by machine number for stable UI
    data.sort(key=lambda r: r["machine_no"])

    resp = Response({"success": True, "plant": plant_no, "machines": data})
    resp["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return resp


@never_cache
@cache_control(no_store=True, no_cache=True, must_revalidate=True, max_age=0)
@api_view(["GET"])
def count52_live(request):
    plant_no = COUNT52_GROUP["plant"]
    data = MACHINE_STATE.summarize(plant_filter=plant_no, stale_after_seconds=999999)
    allowed = set(COUNT52_GROUP["machines"])
    out = [r for r in data if r["machine_no"] in allowed]
    out.sort(key=lambda r: r["machine_no"])
    resp = Response(
        {"success": True, "topic": "COUNT52", "plant": plant_no, "machines": out}
    )
    resp["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    return resp


@never_cache
@api_view(["GET"])
def plant2_raw(request):
    """Return raw Plant 2 messages"""
    try:
        from backend.apps.mqtt.simple_plant2 import get_messages

        messages = get_messages()

        return Response(
            {"success": True, "total_messages": len(messages), "raw_messages": messages}
        )
    except Exception as e:
        return Response(
            {"success": False, "error": str(e), "total_messages": 0, "raw_messages": []}
        )


# ==============================================================
# PLANT 1 + PLANT 2 API UPDATE ONLY
# Paste this block in api/views.py and replace old:
#   - get_tool_info_from_tid_map
#   - plant1_live
#   - plant2_live
#   - get_plant1_machine_history
#   - get_machine_history
# Nothing here changes MQTT / Redis / DB insert logic.
# ==============================================================

from django.views.decorators.cache import never_cache
from rest_framework.decorators import api_view
from rest_framework.response import Response
from django.db import connection


def get_tool_info_from_tid_map(tool_id):
    """EPC / Tool ID se public.tid_map table se full tool/part info fetch karta hai.

    Supports uppercase/lowercase column names and EPC with/without leading e.
    If data is not found, returns {} so UI can show N/A but still show tool_id.
    """
    if not tool_id:
        return {}

    raw_tool_id = str(tool_id).strip()
    if not raw_tool_id:
        return {}

    upper = raw_tool_id.upper()
    if upper in ["NULL", "UNKNOWN", "N/A", "NO DATA", "FAILED", "NONE"]:
        return {}
    if upper.startswith("PLANT1_M") or upper.startswith("PLANT2_M"):
        return {}

    clean_24 = raw_tool_id[:24].strip().lower()
    candidates = []
    for val in [clean_24, raw_tool_id.lower(), raw_tool_id[:24].lower()]:
        val = str(val).strip().lower()
        if not val:
            continue
        if val not in candidates:
            candidates.append(val)
        if val.startswith("e") and val[1:] and val[1:] not in candidates:
            candidates.append(val[1:])
        if (not val.startswith("e")) and len(val) >= 23:
            e_val = "e" + val
            if e_val not in candidates:
                candidates.append(e_val)

    try:
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'tid_map'
                ORDER BY ordinal_position
                """)
            columns = [row[0] for row in cursor.fetchall()]
            if not columns:
                print("❌ public.tid_map table not found")
                return {}

            epc_column = next((col for col in columns if col.upper() == "EPC"), None)
            if not epc_column:
                print(
                    f"❌ EPC column not found in public.tid_map. Available columns: {columns}"
                )
                return {}

            placeholders = ",".join(["%s"] * len(candidates))
            query = (
                f"SELECT * FROM public.tid_map "
                f'WHERE LOWER(TRIM("{epc_column}"::text)) IN ({placeholders}) '
                f"LIMIT 1"
            )
            cursor.execute(query, candidates)
            result = cursor.fetchone()
            if not result:
                return {}

            row_dict = dict(zip(columns, result))

            def get_value(search_key, default="N/A"):
                for col_name, col_value in row_dict.items():
                    if str(col_name).upper() == str(search_key).upper():
                        if col_value in [None, "", "NULL", "None"]:
                            return default
                        return str(col_value).strip()
                return default

            tpm = 0
            try:
                raw_tpm = get_value("TPM")
                if raw_tpm != "N/A":
                    tpm = int(float(raw_tpm))
            except Exception:
                tpm = 0

            model_value = get_value("MODEL")
            data = {
                "customer": get_value("CUSTOMER"),
                "customer_name": get_value("CUSTOMER"),
                "model": model_value,
                "model_name": model_value,
                "part_name": get_value("PART_NAME"),
                "part_number": get_value("PART_NUMBER"),
                "tool_name": get_value("TOOL_NAME"),
                "epc": get_value("EPC", clean_24 or raw_tool_id),
                "tpm": tpm,
            }
            return data
    except Exception as e:
        print(f"❌ TID map lookup error for {tool_id}: {e}")
        return {}


def get_safe_tid_value(tool_info, key, default="N/A"):
    value = (tool_info or {}).get(key, default)
    if value in [None, "", "None", "NULL"]:
        return default
    return value


def _seconds_to_display(total_seconds):
    total_seconds = int(total_seconds or 0)
    if total_seconds < 0:
        total_seconds = 0
    hours = total_seconds // 3600
    minutes = (total_seconds % 3600) // 60
    seconds = total_seconds % 60
    if hours > 0:
        return f"{hours} hr {minutes} min {seconds} sec"
    if minutes > 0:
        return f"{minutes} min {seconds} sec"
    return f"{seconds} sec"


def _normalize_tool_id(tool_id):
    if tool_id in [None, "", "NULL", "UNKNOWN", "N/A", "No data", "Failed", "None"]:
        return None
    clean = str(tool_id).strip().lower()[:24]
    if len(clean) != 24:
        return None
    if any(ch not in "0123456789abcdef" for ch in clean):
        return None
    if clean.startswith("e000"):
        return None
    if not clean.startswith("e2"):
        return None
    return clean


def _parse_valid_shut_height(value):
    if value in [
        None,
        "",
        "0",
        "0.0",
        "0.00",
        0,
        0.0,
        "No data",
        "Failed",
        "None",
        "N/A",
    ]:
        return None
    try:
        num = float(value)
    except Exception:
        return None
    if num <= 10.0:
        return None
    return num


def _is_failed_shut_height_reading(value):
    if value in ["Failed", "failed", "FAILED"]:
        return True
    if value in [None, "", "0", "0.0", "0.00", 0, 0.0, "No data", "None", "N/A"]:
        return False
    try:
        num = float(value)
    except Exception:
        return False
    return 0 < num <= 10.0


def _extract_tool_id_from_text(text):
    try:
        import re

        matches = re.findall(r"e2[0-9a-fA-F]{22}", str(text or ""))
        for match in matches:
            clean = _normalize_tool_id(match)
            if clean:
                return clean
    except Exception:
        pass
    return None


def _tid_payload(tool_id):
    clean_tool_id = _normalize_tool_id(tool_id)
    if not clean_tool_id:
        return {
            "tool_id": tool_id or "N/A",
            "epc": tool_id or "N/A",
            "customer": "N/A",
            "customer_name": "N/A",
            "model": "N/A",
            "model_name": "N/A",
            "part_name": "N/A",
            "part_number": "N/A",
            "tool_name": "N/A",
            "tool_tpm": 0,
            "tool_customer": "N/A",
            "tool_model": "N/A",
            "tool_part_name": "N/A",
            "tool_part_number": "N/A",
            "tool_epc": tool_id or "N/A",
        }

    info = get_tool_info_from_tid_map(clean_tool_id)
    customer = get_safe_tid_value(info, "customer")
    model = get_safe_tid_value(info, "model_name")
    part_name = get_safe_tid_value(info, "part_name")
    part_number = get_safe_tid_value(info, "part_number")
    tool_name = get_safe_tid_value(info, "tool_name")
    epc = get_safe_tid_value(info, "epc", clean_tool_id)
    tpm = int((info or {}).get("tpm", 0) or 0)
    return {
        "tool_id": clean_tool_id,
        "epc": epc,
        "customer": customer,
        "customer_name": customer,
        "model": model,
        "model_name": model,
        "part_name": part_name,
        "part_number": part_number,
        "tool_name": tool_name,
        "tool_tpm": tpm,
        # old FE keys
        "tool_customer": customer,
        "tool_model": model,
        "tool_part_name": part_name,
        "tool_part_number": part_number,
        "tool_epc": epc,
    }


def _to_ist_naive(dt, ist_tz):
    if dt is None:
        return None
    if dt.tzinfo is not None:
        return dt.astimezone(ist_tz).replace(tzinfo=None, microsecond=0)
    return dt.replace(microsecond=0)


def _get_current_hour_count_from_db(data_table, machine_no, start_naive, end_naive):
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT COALESCE(SUM(count), 0)
                FROM {data_table}
                WHERE machine_no = %s
                  AND timestamp >= %s
                  AND timestamp < %s
                """,
                [str(machine_no), start_naive, end_naive],
            )
            row = cursor.fetchone()
            return int(row[0] or 0) if row else 0
    except Exception:
        return 0


def _plant_live_common(
    request,
    plant_no,
    plant_location,
    data_table,
    state_obj,
    topic_mapping,
    get_machine_group_func,
    group_names,
):
    try:
        from apps.machines.machine_state import MACHINE_STATE
        import pytz
        from datetime import datetime, timedelta
        from time import perf_counter

        live_request_started_at = perf_counter()
        ist_tz = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.now(ist_tz)

        all_mapped_machines = set()
        for machines in topic_mapping.values():
            all_mapped_machines.update(machines)
        all_mapped_machines = sorted(all_mapped_machines)

        live_machines = MACHINE_STATE.summarize(
            plant_filter=plant_no, stale_after_seconds=300
        )
        live_by_machine = {
            int(m.get("machine_no")): dict(m)
            for m in live_machines
            if m.get("plant") == plant_no and m.get("machine_no") is not None
        }

        current_shift = state_obj.get_shift_from_time(now_ist)
        current_hour = now_ist.replace(minute=0, second=0, microsecond=0)
        previous_hour_start = current_hour - timedelta(hours=1)
        shift_start = state_obj.get_shift_start_datetime(now_ist)
        today_start = now_ist.replace(hour=0, minute=0, second=0, microsecond=0)

        now_naive = _to_ist_naive(now_ist, ist_tz)
        today_start_naive = _to_ist_naive(today_start, ist_tz)
        shift_start_naive = _to_ist_naive(shift_start, ist_tz)
        current_hour_naive = _to_ist_naive(current_hour, ist_tz)
        previous_hour_start_naive = _to_ist_naive(previous_hour_start, ist_tz)
        # ==========================================================
        # TIMEZONE-AWARE BOUNDARIES FOR IDEAL TABLE
        #
        # ideal_start_at / ideal_end_at = TIMESTAMP WITH TIME ZONE
        # So NEVER use *_naive values for this table.
        # ==========================================================

        now_ideal_tz = now_ist
        today_start_ideal_tz = today_start
        shift_start_ideal_tz = shift_start
        current_hour_ideal_tz = current_hour

        bulk_current_hour = {}
        bulk_last_hour = {}
        bulk_cumulative = {}
        bulk_ideal_today = {}
        bulk_ideal_shift = {}
        bulk_ideal_hour = {}
        bulk_latest_tool = {}
        bulk_latest_shut_height = {}
        bulk_first_machine_on = {}
        bulk_first_count = {}

        def execute_live_query(cursor, label, sql, params):
            started_at = perf_counter()
            try:
                cursor.execute(sql, params)
            finally:
                elapsed_seconds = perf_counter() - started_at
                if elapsed_seconds >= 2:
                    print(
                        f"⏱ Plant {plant_no} live SQL slow: "
                        f"{label} took {elapsed_seconds:.2f}s"
                    )

        def fetch_live_rows(cursor, label):
            started_at = perf_counter()
            rows = cursor.fetchall()
            elapsed_seconds = perf_counter() - started_at
            if elapsed_seconds >= 2:
                print(
                    f"⏱ Plant {plant_no} live DB fetch slow: "
                    f"{label} fetched {len(rows)} rows in "
                    f"{elapsed_seconds:.2f}s"
                )
            return rows

        def add_ideal_row(target, machine_key, online_seconds, offline_seconds):
            target[str(machine_key).strip()] = {
                "ONLINE": int(online_seconds or 0),
                "OFFLINE": int(offline_seconds or 0),
            }

        def empty_ideal_summary():
            return {"ONLINE": 0, "OFFLINE": 0}

        try:
            with connection.cursor() as cursor:
                # Aggregate current hour, previous hour and first production
                # time in one timestamp-bounded pass over the plant table.
                # The dashboard used to scan this table separately for each
                # metric, which became expensive as the MQTT history grew.
                production_scan_start = min(
                    previous_hour_start_naive, shift_start_naive
                )
                execute_live_query(
                    cursor,
                    "production_metrics",
                    f"""
                    SELECT
                        TRIM(machine_no::text) AS machine_key,
                        COALESCE(SUM(count) FILTER (
                            WHERE timestamp >= %s AND timestamp < %s
                        ), 0) AS current_hour_count,
                        COALESCE(SUM(count) FILTER (
                            WHERE timestamp >= %s AND timestamp < %s
                        ), 0) AS last_hour_count,
                        MIN(timestamp) FILTER (
                            WHERE timestamp >= %s
                              AND timestamp < %s
                              AND COALESCE(count, 0) > 0
                        ) AS first_count_time
                    FROM {data_table}
                    WHERE timestamp >= %s AND timestamp < %s
                    GROUP BY TRIM(machine_no::text)
                    """,
                    [
                        current_hour_naive,
                        now_naive,
                        previous_hour_start_naive,
                        current_hour_naive,
                        shift_start_naive,
                        now_naive,
                        production_scan_start,
                        now_naive,
                    ],
                )
                for (
                    machine_key,
                    current_hour_count,
                    last_hour_count,
                    first_count_time,
                ) in fetch_live_rows(cursor, "production_metrics"):
                    machine_key = str(machine_key).strip()
                    bulk_current_hour[machine_key] = int(current_hour_count or 0)
                    bulk_last_hour[machine_key] = int(last_hour_count or 0)
                    if first_count_time is not None:
                        # plant1_data / plant2_data timestamp is local DB time.
                        if first_count_time.tzinfo is None:
                            first_count_time = ist_tz.localize(first_count_time)
                        else:
                            first_count_time = first_count_time.astimezone(ist_tz)
                        bulk_first_count[machine_key] = first_count_time

                # Latest shift cumulative.
                execute_live_query(
                    cursor,
                    "shift_cumulative",
                    f"""
                    SELECT DISTINCT ON (TRIM(machine_no::text))
                        TRIM(machine_no::text) AS machine_key,
                        COALESCE(cumulative_count, 0) AS cumulative_count
                    FROM {data_table}
                    WHERE shift = %s
                      AND timestamp >= %s
                      AND timestamp < %s
                    ORDER BY TRIM(machine_no::text), timestamp DESC
                    """,
                    [current_shift, shift_start_naive, now_naive],
                )
                for machine_key, cumulative_count in fetch_live_rows(
                    cursor, "shift_cumulative"
                ):
                    bulk_cumulative[str(machine_key).strip()] = int(
                        cumulative_count or 0
                    )

                # ==========================================================
                # FIRST MACHINE ON TIME OF CURRENT SHIFT
                #
                # Source:
                # live_data."Machine_Event_Logs"
                #
                # IMPORTANT:
                # - First ON only.
                # - Later OFF -> ON does NOT change this time.
                # - Backend restart does NOT change this time.
                # - New shift automatically starts with blank value.
                # ==========================================================

                execute_live_query(
                    cursor,
                    "machine_on_time",
                    """
                    SELECT
                        TRIM(machine_no::text) AS machine_key,
                        MIN(timestamp) AS first_on_time
                    FROM live_data."Machine_Event_Logs"
                    WHERE plant_no = %s
                      AND UPPER(TRIM(event_type)) = 'ON'
                      AND timestamp >= %s::timestamp WITH TIME ZONE
                      AND timestamp < %s::timestamp WITH TIME ZONE
                    GROUP BY TRIM(machine_no::text)
                    """,
                    [
                        plant_no,
                        shift_start,
                        now_ist,
                    ],
                )

                for machine_key, first_on_time in fetch_live_rows(
                    cursor, "machine_on_time"
                ):

                    if first_on_time is None:
                        continue

                    # Machine_Event_Logs uses timestamp WITH TIME ZONE.
                    if first_on_time.tzinfo is None:
                        first_on_time = ist_tz.localize(first_on_time)
                    else:
                        first_on_time = first_on_time.astimezone(ist_tz)

                    bulk_first_machine_on[str(machine_key).strip()] = first_on_time

                # Ideal summaries: today, current shift, current hour.
                # ==========================================================

                # ==========================================================
                # IDEAL SUMMARY - PHYSICAL EVENT BASED
                #
                # Rules:
                # 1. ONLINE + OFFLINE both qualify only after 180 sec.
                # 2. Duplicate / overlapping DB rows count only once.
                # 3. OFFLINE HOUR_CHANGE pieces are joined as one event.
                # 4. Events crossing hour boundary are clipped correctly.
                # 5. OPEN/current event is NOT included here.
                #    Current live time is added separately below.
                # ==========================================================

                ideal_summary_rows = None
                prepared_ideal_rows = None
                ideal_summary_lookback = min(
                    today_start_ideal_tz,
                    shift_start_ideal_tz,
                    current_hour_ideal_tz,
                ) - timedelta(hours=1)

                def fill_ideal_summary(
                    target,
                    start_bound,
                    end_bound,
                ):

                    nonlocal ideal_summary_rows, prepared_ideal_rows

                    # One-hour lookback is important.
                    #
                    # Example:
                    # OFFLINE:
                    # 12:58 -> 13:00 HOUR_CHANGE
                    # 13:00 -> 13:04 MACHINE_ON
                    #
                    # For 13:00 hour we still need to understand
                    # that both rows belong to one 6-minute event.
                    lookback_start = start_bound - timedelta(hours=1)

                    # ==========================================================
                    # DO NOT FILTER Ideal rows using stored shift column.
                    #
                    # Physical start/end clipping below decides how much time
                    # belongs to the requested current shift.
                    #
                    # This correctly handles an event crossing a shift boundary.
                    # ==========================================================

                    if ideal_summary_rows is None:
                        execute_live_query(
                            cursor,
                            "ideal_summary",
                            """
                            SELECT
                                TRIM(machine_no::text) AS machine_key,
                                UPPER(TRIM(ideal_mode)) AS mode,
                                ideal_start_at,
                                ideal_end_at,
                                UPPER(TRIM(COALESCE(closed_by, ''))) AS closed_by
                            FROM live_data.ideal_time_segments_reason
                            WHERE TRIM(plant_location) = %s
                              AND UPPER(TRIM(ideal_mode)) IN ('ONLINE', 'OFFLINE')
                              AND ideal_start_at IS NOT NULL
                              AND ideal_end_at IS NOT NULL
                              AND ideal_time IS NOT NULL
                              AND ideal_start_at < %s::timestamp WITH TIME ZONE
                              AND ideal_end_at > %s::timestamp WITH TIME ZONE
                            """,
                            [plant_location, now_ideal_tz, ideal_summary_lookback],
                        )
                        ideal_summary_rows = fetch_live_rows(
                            cursor, "ideal_summary"
                        )

                    # Normalize, group and sort the DB rows once. Today,
                    # shift and hour summaries reuse these prepared rows.
                    if prepared_ideal_rows is None:
                        prepare_started_at = perf_counter()
                        prepared_ideal_rows = {}

                        for (
                            machine_key,
                            mode,
                            row_start,
                            row_end,
                            closed_by,
                        ) in ideal_summary_rows:
                            if (
                                row_start is None
                                or row_end is None
                                or row_end <= row_start
                            ):
                                continue

                            machine_key = str(machine_key).strip()
                            mode = str(mode or "").strip().upper()
                            if mode not in {"ONLINE", "OFFLINE"}:
                                continue

                            prepared_ideal_rows.setdefault(
                                (machine_key, mode), []
                            ).append(
                                (
                                    row_start,
                                    row_end,
                                    str(closed_by or "").strip().upper(),
                                )
                            )

                        for rows in prepared_ideal_rows.values():
                            rows.sort(key=lambda item: (item[0], item[1]))

                        prepare_elapsed = perf_counter() - prepare_started_at
                        if prepare_elapsed >= 2:
                            print(
                                f"⏱ Plant {plant_no} ideal rows prepare: "
                                f"{len(ideal_summary_rows)} rows in "
                                f"{prepare_elapsed:.2f}s"
                            )

                    # Build physical events from the same qualifying rows as
                    # before. Prepared lists are already sorted, so each
                    # summary no longer repeats normalization/group/sort work.
                    for (machine_key, mode), rows in prepared_ideal_rows.items():
                        relevant_rows = (
                            row
                            for row in rows
                            if row[0] < end_bound and row[1] > lookback_start
                        )

                        physical_events = []

                        for (
                            row_start,
                            row_end,
                            closed_by,
                        ) in relevant_rows:

                            if not physical_events:

                                physical_events.append(
                                    {
                                        "start": row_start,
                                        "end": row_end,
                                        # True means next exact-touching
                                        # row belongs to same HOUR_CHANGE chain.
                                        "ends_with_hour_change": (
                                            closed_by == "HOUR_CHANGE"
                                        ),
                                    }
                                )

                                continue

                            last_event = physical_events[-1]

                            # ----------------------------------------------
                            # Duplicate / overlapping row
                            # ----------------------------------------------

                            overlaps = row_start < last_event["end"]

                            # ----------------------------------------------
                            # Valid OFFLINE hour continuation
                            #
                            # 12:30 -> 13:00 HOUR_CHANGE
                            # 13:00 -> 14:00 HOUR_CHANGE
                            #
                            # must become ONE physical event.
                            # ----------------------------------------------

                            hour_continuation = (
                                row_start == last_event["end"]
                                and last_event["ends_with_hour_change"]
                            )

                            if overlaps or hour_continuation:

                                if row_end > last_event["end"]:

                                    last_event["end"] = row_end

                                    last_event["ends_with_hour_change"] = (
                                        closed_by == "HOUR_CHANGE"
                                    )

                                elif (
                                    row_end == last_event["end"]
                                    and closed_by == "HOUR_CHANGE"
                                ):

                                    last_event["ends_with_hour_change"] = True

                            else:

                                physical_events.append(
                                    {
                                        "start": row_start,
                                        "end": row_end,
                                        "ends_with_hour_change": (
                                            closed_by == "HOUR_CHANGE"
                                        ),
                                    }
                                )

                        # --------------------------------------------------
                        # Calculate qualified physical time
                        # --------------------------------------------------

                        total_seconds = 0

                        for event in physical_events:

                            physical_seconds = int(
                                (event["end"] - event["start"]).total_seconds()
                            )

                            # ==================================================
                            # SAME 3-MINUTE RULE FOR BOTH MODES
                            #
                            # Old garbage:
                            # OFFLINE 11 sec -> ignored
                            # OFFLINE 20 sec -> ignored
                            #
                            # ONLINE 90 sec -> ignored
                            #
                            # Valid:
                            # 12:58 -> 13:04 = 360 sec
                            # even if DB contains HOUR_CHANGE pieces.
                            # ==================================================

                            if physical_seconds < 180:
                                continue

                            # Only count portion belonging
                            # to Today / Shift / Current Hour.
                            clipped_start = max(
                                event["start"],
                                start_bound,
                            )

                            clipped_end = min(
                                event["end"],
                                end_bound,
                            )

                            if clipped_end <= clipped_start:
                                continue

                            total_seconds += int(
                                (clipped_end - clipped_start).total_seconds()
                            )

                        target.setdefault(
                            machine_key,
                            {
                                "ONLINE": 0,
                                "OFFLINE": 0,
                            },
                        )

                        target[machine_key][mode] = total_seconds

                # ==========================================================
                # TODAY / SHIFT / CURRENT HOUR
                # ==========================================================

                ideal_summary_started_at = perf_counter()

                for (
                    target,
                    start_bound,
                    end_bound,
                ) in [
                    (
                        bulk_ideal_today,
                        today_start_ideal_tz,
                        now_ideal_tz,
                    ),
                    (
                        bulk_ideal_shift,
                        shift_start_ideal_tz,
                        now_ideal_tz,
                    ),
                    (
                        bulk_ideal_hour,
                        current_hour_ideal_tz,
                        now_ideal_tz,
                    ),
                ]:

                    fill_ideal_summary(
                        target,
                        start_bound,
                        end_bound,
                    )

                ideal_summary_elapsed = perf_counter() - ideal_summary_started_at
                if ideal_summary_elapsed >= 2:
                    print(
                        f"⏱ Plant {plant_no} ideal summary Python: "
                        f"{ideal_summary_elapsed:.2f}s over "
                        f"{len(ideal_summary_rows or [])} rows"
                    )

                # Latest valid tool id in current shift.
                execute_live_query(
                    cursor,
                    "latest_tool",
                    f"""
                    SELECT DISTINCT ON (TRIM(machine_no::text))
                        TRIM(machine_no::text) AS machine_key,
                        LOWER(LEFT(TRIM(tool_id::text), 24)) AS clean_tool_id
                    FROM {data_table}
                    WHERE timestamp >= %s
                      AND timestamp < %s
                      AND tool_id IS NOT NULL
                      AND LOWER(LEFT(TRIM(tool_id::text), 24)) ~ '^e2[0-9a-f]{{22}}$'
                      AND LOWER(LEFT(TRIM(tool_id::text), 24)) NOT LIKE 'e000%%'
                    ORDER BY TRIM(machine_no::text), timestamp DESC
                    """,
                    [shift_start_naive, now_naive],
                )
                for machine_key, tool_id in fetch_live_rows(
                    cursor, "latest_tool"
                ):
                    bulk_latest_tool[str(machine_key).strip()] = tool_id

                # Latest valid shut height in current shift.
                execute_live_query(
                    cursor,
                    "latest_shut_height",
                    f"""
                    WITH valid_height AS (
                        SELECT
                            TRIM(machine_no::text) AS machine_key,
                            timestamp,
                            CASE
                                WHEN TRIM(shut_height::text) ~ '^[0-9]+(\\.[0-9]+)?$'
                                THEN TRIM(shut_height::text)::numeric
                                ELSE NULL
                            END AS height_value
                        FROM {data_table}
                        WHERE timestamp >= %s
                          AND timestamp < %s
                    )
                    SELECT DISTINCT ON (machine_key)
                        machine_key,
                        height_value
                    FROM valid_height
                    WHERE height_value > 10
                    ORDER BY machine_key, timestamp DESC
                    """,
                    [shift_start_naive, now_naive],
                )
                for machine_key, height_value in fetch_live_rows(
                    cursor, "latest_shut_height"
                ):
                    bulk_latest_shut_height[str(machine_key).strip()] = float(
                        height_value
                    )

        except Exception as e:
            print(f"❌ Plant {plant_no} live bulk query error: {e}")

        machine_build_started_at = perf_counter()
        enhanced_machines = []
        problem_machines = []

        for machine_no in all_mapped_machines:
            m_str = str(machine_no)
            machine_data = live_by_machine.get(machine_no)
            try:
                idle_status = state_obj.idle_tracker.get_idle_status(
                    machine_no, now_ist
                )
                status_info = state_obj.get_machine_status(machine_no)

                is_on = bool(status_info.get("machine_on"))
                is_producing = bool(status_info.get("is_producing"))

                db_ideal_today = bulk_ideal_today.get(m_str, empty_ideal_summary())
                db_ideal_shift = bulk_ideal_shift.get(m_str, empty_ideal_summary())
                db_ideal_hour = bulk_ideal_hour.get(m_str, empty_ideal_summary())

                live_ideal_mode = None
                live_ideal_seconds = 0
                live_ideal_hour_seconds = 0
                online_live_prefix_seconds = 0
                offline_live_prefix_seconds = 0

                last_signal_time = None
                last_count_time_map = getattr(state_obj, "last_count_time", {})
                machine_json_status = getattr(state_obj, "machine_json_status", {})
                machine_on_since = getattr(
                    state_obj,
                    "machine_on_since",
                    {},
                )
                if (
                    machine_no in last_count_time_map
                    and machine_no in machine_json_status
                ):
                    last_signal_time = max(
                        last_count_time_map[machine_no],
                        machine_json_status[machine_no]["last_json_time"],
                    )
                elif machine_no in last_count_time_map:
                    last_signal_time = last_count_time_map[machine_no]
                elif machine_no in machine_json_status:
                    last_signal_time = machine_json_status[machine_no]["last_json_time"]

                if last_signal_time and last_signal_time < shift_start:
                    last_signal_time = None

                offline_since_str = None
                offline_duration_minutes = None

                if not is_on:
                    offline_since_obj = last_signal_time or shift_start
                    offline_since_str = offline_since_obj.strftime("%H:%M:%S")
                    offline_duration_minutes = int(
                        max(0, (now_ist - offline_since_obj).total_seconds()) / 60
                    )
                    live_ideal_mode = "OFFLINE"
                    live_ideal_seconds = max(
                        0, int((now_ist - offline_since_obj).total_seconds())
                    )
                    live_ideal_hour_seconds = max(
                        0,
                        int(
                            (
                                now_ist - max(offline_since_obj, current_hour)
                            ).total_seconds()
                        ),
                    )

                    # ==========================================================
                    # OFFLINE HOUR-BOUNDARY EDGE CASE
                    #
                    # Example:

                    if live_ideal_seconds >= 180 and offline_since_obj < current_hour:

                        prefix_start = max(
                            offline_since_obj,
                            shift_start,
                        )

                        prefix_seconds = max(
                            0,
                            int((current_hour - prefix_start).total_seconds()),
                        )

                        # If prefix itself is already >=180,
                        # fill_ideal_summary() already counted it.
                        # Add only the short prefix that it intentionally skipped.
                        if 0 < prefix_seconds < 180:
                            offline_live_prefix_seconds = prefix_seconds

                # These values do NOT change after server restart
                # and do NOT change after later OFF/ON or idle/run cycles.
                # They reset automatically when shift changes because
                # the DB query window changes to the new shift.
                # ==========================================================

                on_since_str = None
                first_count_str = None
                time_to_first_count = None

                first_on_obj = bulk_first_machine_on.get(m_str)
                first_count_obj = bulk_first_count.get(m_str)

                # ----------------------------------------------------------
                # MACHINE ON AT
                # ----------------------------------------------------------

                if first_on_obj is not None:

                    on_since_str = first_on_obj.strftime("%H:%M:%S")

                # ----------------------------------------------------------
                # START PRODUCTION AT
                # ----------------------------------------------------------

                if first_count_obj is not None:

                    first_count_str = first_count_obj.strftime("%H:%M:%S")

                # ----------------------------------------------------------
                # DELAY: MACHINE ON -> FIRST PRODUCTION COUNT
                # ----------------------------------------------------------

                if (
                    first_on_obj is not None
                    and first_count_obj is not None
                    and first_count_obj >= first_on_obj
                ):

                    time_to_first_count = max(
                        0,
                        int((first_count_obj - first_on_obj).total_seconds() / 60),
                    )

                segment_info = getattr(state_obj, "machine_segments", {}).get(
                    machine_no, {}
                )
                segment_shut_height = (
                    segment_info.get("shut_height")
                    if isinstance(segment_info, dict)
                    else None
                )
                status_shut_height = status_info.get("shut_height")

                if _is_failed_shut_height_reading(status_shut_height):
                    final_shut_height = "Failed"
                else:
                    final_shut_height = (
                        _parse_valid_shut_height(status_shut_height)
                        or _parse_valid_shut_height(segment_shut_height)
                        or bulk_latest_shut_height.get(m_str)
                        or "No data"
                    )

                safe_current_tool_id = (
                    _normalize_tool_id(status_info.get("tool_id"))
                    or _normalize_tool_id(
                        segment_info.get("tool_id")
                        if isinstance(segment_info, dict)
                        else None
                    )
                    or bulk_latest_tool.get(m_str)
                    or "N/A"
                )

                if is_on and (not is_producing) and idle_status.get("is_idle"):
                    live_ideal_mode = "ONLINE"
                    online_start_obj = last_count_time_map.get(machine_no)

                    if not online_start_obj or online_start_obj < shift_start:
                        online_start_obj = machine_on_since.get(
                            machine_no,
                            shift_start,
                        )

                    # IMPORTANT:
                    # Current shift total must never start
                    # before current shift boundary.
                    online_start_obj = max(
                        online_start_obj,
                        shift_start,
                    )

                    live_ideal_seconds = max(
                        0,
                        int((now_ist - online_start_obj).total_seconds()),
                    )

                    live_ideal_hour_seconds = max(
                        0,
                        int(
                            (
                                now_ist
                                - max(
                                    online_start_obj,
                                    current_hour,
                                )
                            ).total_seconds()
                        ),
                    )
                    live_ideal_hour_seconds = max(
                        0,
                        int(
                            (
                                now_ist - max(online_start_obj, current_hour)
                            ).total_seconds()
                        ),
                    )

                    # ==========================================================
                    # ONLINE HOUR-BOUNDARY EDGE CASE
                    #
                    # ONLINE is also physically hour-split.
                    #
                    # If first HOUR_CHANGE piece is < 180 sec but complete
                    # logical event has qualified, preserve that small prefix.
                    # ==========================================================

                    if live_ideal_seconds >= 180 and online_start_obj < current_hour:

                        prefix_start = max(
                            online_start_obj,
                            shift_start,
                        )

                        prefix_seconds = max(
                            0,
                            int((current_hour - prefix_start).total_seconds()),
                        )

                        if 0 < prefix_seconds < 180:
                            online_live_prefix_seconds = prefix_seconds

                # ==========================================================
                # FINAL IDEAL TOTAL CALCULATION
                #
                # ONLINE:
                #   ONLINE is not hour-split.
                #   Therefore current full ONLINE event is added.
                #
                # OFFLINE:
                #   OFFLINE IS hour-split.
                #   Previous completed hours are already in DB.
                #   Therefore add ONLY current-hour OPEN tail.
                # ==========================================================

                online_ideal_today_seconds = db_ideal_today["ONLINE"] + (
                    (online_live_prefix_seconds + live_ideal_hour_seconds)
                    if live_ideal_mode == "ONLINE"
                    else 0
                )

                offline_ideal_today_seconds = db_ideal_today["OFFLINE"] + (
                    (offline_live_prefix_seconds + live_ideal_hour_seconds)
                    if live_ideal_mode == "OFFLINE"
                    else 0
                )

                online_ideal_shift_seconds = db_ideal_shift["ONLINE"] + (
                    (online_live_prefix_seconds + live_ideal_hour_seconds)
                    if live_ideal_mode == "ONLINE"
                    else 0
                )

                offline_ideal_shift_seconds = db_ideal_shift["OFFLINE"] + (
                    (offline_live_prefix_seconds + live_ideal_hour_seconds)
                    if live_ideal_mode == "OFFLINE"
                    else 0
                )

                online_ideal_hour_seconds = db_ideal_hour["ONLINE"] + (
                    live_ideal_hour_seconds if live_ideal_mode == "ONLINE" else 0
                )

                offline_ideal_hour_seconds = db_ideal_hour["OFFLINE"] + (
                    live_ideal_hour_seconds if live_ideal_mode == "OFFLINE" else 0
                )

                pending_reason = getattr(state_obj, "pending_reasons", {}).get(
                    machine_no
                )

                has_pending_reason = bool(pending_reason)

                exact_data = {
                    "machine_no": machine_no,
                    "current_hour_count": bulk_current_hour.get(m_str, 0),
                    "last_hour_count": bulk_last_hour.get(m_str, 0),
                    "cumulative_count": bulk_cumulative.get(m_str, 0),
                    "idle_time": online_ideal_hour_seconds + offline_ideal_hour_seconds,
                    "total_shift_idle_time": online_ideal_shift_seconds
                    + offline_ideal_shift_seconds,
                    "live_ideal_mode": live_ideal_mode,
                    # Full current physical event.
                    # Mainly used for ONLINE Ideal.
                    "live_ideal_time": live_ideal_seconds,
                    # Current clock-hour portion only.
                    # Mainly used for current OFFLINE tail.
                    "live_ideal_hour_time": live_ideal_hour_seconds,
                    "live_ideal_display": _seconds_to_display(live_ideal_seconds),
                    "live_ideal_hour_display": _seconds_to_display(
                        live_ideal_hour_seconds
                    ),
                    # ==========================================================
                    "stored_online_ideal_shift": int(
                        db_ideal_shift.get("ONLINE", 0) or 0
                    ),
                    "stored_offline_ideal_shift": int(
                        (
                            db_ideal_shift.get(
                                "OFFLINE",
                                0,
                            )
                            or 0
                        )
                        + (
                            offline_live_prefix_seconds
                            if live_ideal_mode == "OFFLINE"
                            else 0
                        )
                    ),
                    "online_ideal_this_hour": online_ideal_hour_seconds,
                    "offline_ideal_this_hour": offline_ideal_hour_seconds,
                    "total_ideal_this_hour": online_ideal_hour_seconds
                    + offline_ideal_hour_seconds,
                    "online_ideal_this_hour_display": _seconds_to_display(
                        online_ideal_hour_seconds
                    ),
                    "offline_ideal_this_hour_display": _seconds_to_display(
                        offline_ideal_hour_seconds
                    ),
                    "total_ideal_this_hour_display": _seconds_to_display(
                        online_ideal_hour_seconds + offline_ideal_hour_seconds
                    ),
                    "online_ideal_shift": online_ideal_shift_seconds,
                    "offline_ideal_shift": offline_ideal_shift_seconds,
                    "total_ideal_shift": online_ideal_shift_seconds
                    + offline_ideal_shift_seconds,
                    "online_ideal_shift_display": _seconds_to_display(
                        online_ideal_shift_seconds
                    ),
                    "offline_ideal_shift_display": _seconds_to_display(
                        offline_ideal_shift_seconds
                    ),
                    "total_ideal_shift_display": _seconds_to_display(
                        online_ideal_shift_seconds + offline_ideal_shift_seconds
                    ),
                    "online_ideal_today": online_ideal_today_seconds,
                    "offline_ideal_today": offline_ideal_today_seconds,
                    "total_ideal_today": online_ideal_today_seconds
                    + offline_ideal_today_seconds,
                    "online_ideal_today_display": _seconds_to_display(
                        online_ideal_today_seconds
                    ),
                    "offline_ideal_today_display": _seconds_to_display(
                        offline_ideal_today_seconds
                    ),
                    "total_ideal_today_display": _seconds_to_display(
                        online_ideal_today_seconds + offline_ideal_today_seconds
                    ),
                    "shift": current_shift,
                    "machine_on": is_on,
                    "is_producing": is_producing,
                    "has_pending_reason": has_pending_reason,
                    "has_count_data": status_info.get("has_count_data", False),
                    "has_json_data": status_info.get("has_json_data", False),
                    "count_seconds_ago": status_info.get("count_seconds_ago"),
                    "json_seconds_ago": status_info.get("json_seconds_ago"),
                    "current_tool_id": safe_current_tool_id,
                    "tool_id": safe_current_tool_id,
                    "shut_height": final_shut_height,
                    "current_shut_height": final_shut_height,
                    "data_source": status_info.get("data_source", "NONE"),
                    "on_since": on_since_str,
                    "first_count_at": first_count_str,
                    "time_to_first_count": time_to_first_count,
                    "offline_since": offline_since_str,
                    "offline_duration_minutes": offline_duration_minutes,
                    "last_activity": (
                        last_count_time_map[machine_no].strftime("%H:%M:%S")
                        if machine_no in last_count_time_map
                        and last_count_time_map[machine_no] >= shift_start
                        else "Never"
                    ),
                    "live_idle_time": idle_status.get("live_idle_time", "0m"),
                    "accumulated_idle_time": idle_status.get(
                        "accumulated_idle_time", "0m"
                    ),
                    "hourly_idle_total": idle_status.get("hourly_idle_total", 0),
                    "is_idle": idle_status.get("is_idle", False),
                    "idle_type": idle_status.get("idle_type"),
                    "status": (
                        "OFFLINE" if not is_on else idle_status.get("status", "ONLINE")
                    ),
                    "machine_group": get_machine_group_func(machine_no),
                    "plant": plant_no,
                }

                m_data = machine_data or {
                    "plant": plant_no,
                    "machine_no": machine_no,
                    "tool_id": (
                        safe_current_tool_id
                        if safe_current_tool_id != "N/A"
                        else f"PLANT{plant_no}_M{machine_no:02d}"
                    ),
                    "count": 0,
                    "shut_height": final_shut_height,
                    "last_seen": "JSON only" if is_on else "Not active",
                    "status": exact_data["status"],
                }
                m_data.update(exact_data)
                m_data.update(_tid_payload(safe_current_tool_id))
                m_data["tool_id"] = safe_current_tool_id
                m_data["current_tool_id"] = safe_current_tool_id
                m_data["machine_group"] = get_machine_group_func(machine_no)

                problem_detected = (
                    is_on and (not is_producing) and idle_status.get("is_idle")
                )
                m_data["problem_detected"] = problem_detected
                if problem_detected:
                    problem_machines.append(machine_no)

                enhanced_machines.append(m_data)
            except Exception as e:
                print(f"⚠️ Plant {plant_no} M{machine_no} live API error: {e}")
                enhanced_machines.append(
                    {
                        "plant": plant_no,
                        "machine_no": machine_no,
                        "tool_id": f"PLANT{plant_no}_M{machine_no:02d}",
                        "current_tool_id": "N/A",
                        "count": 0,
                        "shut_height": "No data",
                        "current_hour_count": 0,
                        "last_hour_count": 0,
                        "cumulative_count": 0,
                        "shift": current_shift,
                        "machine_group": get_machine_group_func(machine_no),
                        "machine_on": False,
                        "is_producing": False,
                        "problem_detected": False,
                        "status": "OFFLINE",
                        "idle_time": 0,
                        "total_shift_idle_time": 0,
                        "tool_customer": "N/A",
                        "tool_model": "N/A",
                        "tool_part_name": "N/A",
                        "tool_part_number": "N/A",
                        "tool_name": "N/A",
                        "tool_epc": "N/A",
                    }
                )

        machine_build_elapsed = perf_counter() - machine_build_started_at
        if machine_build_elapsed >= 2:
            print(
                f"⏱ Plant {plant_no} machine state/payload build: "
                f"{machine_build_elapsed:.2f}s for "
                f"{len(all_mapped_machines)} machines"
            )

        enhanced_machines.sort(key=lambda x: int(x.get("machine_no", 0)))
        on_machines = [m for m in enhanced_machines if m.get("machine_on")]
        producing_machines = [m for m in enhanced_machines if m.get("is_producing")]

        groups_summary = {}
        for group in group_names:
            group_machines = [
                m for m in enhanced_machines if m.get("machine_group") == group
            ]
            if group_machines:
                groups_summary[group] = {
                    "total": len(group_machines),
                    "on": len([m for m in group_machines if m.get("machine_on")]),
                    "producing": len(
                        [m for m in group_machines if m.get("is_producing")]
                    ),
                    "problems": len(
                        [m for m in group_machines if m.get("problem_detected")]
                    ),
                }

        response = Response(
            {
                "success": True,
                "total_machines": len(enhanced_machines),
                "on_count": len(on_machines),
                "producing_count": len(producing_machines),
                "problem_count": len(problem_machines),
                "problem_machines": problem_machines,
                "groups_summary": groups_summary,
                "machines": enhanced_machines,
                "plant": plant_no,
            }
        )
        response["Cache-Control"] = "no-cache, no-store, must-revalidate, max-age=0"
        response["Pragma"] = "no-cache"
        response["Expires"] = "0"
        live_elapsed_seconds = perf_counter() - live_request_started_at
        if live_elapsed_seconds >= 3:
            print(
                f"⏱ Plant {plant_no} live request total: "
                f"{live_elapsed_seconds:.2f}s"
            )
        return response
    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response(
            {"success": False, "error": str(e), "machines": [], "plant": plant_no},
            status=500,
        )


@never_cache
@api_view(["GET"])
def plant1_live(request):
    from apps.mqtt.simple_plant1 import (
        PLANT1_EXACT_REQUIREMENT_STATE,
        TOPIC_MACHINE_MAPPING,
        get_machine_group,
    )

    return _plant_live_common(
        request=request,
        plant_no=1,
        plant_location="Plant 1",
        data_table="live_data.plant1_data",
        state_obj=PLANT1_EXACT_REQUIREMENT_STATE,
        topic_mapping=TOPIC_MACHINE_MAPPING,
        get_machine_group_func=get_machine_group,
        group_names=[
            "JJ5",
            "JJ6",
            "JJ7",
            "JJ8",
            "JJ9",
            "JJ10",
            "JJ11",
            "JJ12",
            "JJ13",
            "JJ14",
            "JJ15",
        ],
    )


@never_cache
@api_view(["GET"])
def plant2_live(request):
    from apps.mqtt.simple_plant2 import (
        PLANT2_EXACT_REQUIREMENT_STATE,
        TOPIC_MACHINE_MAPPING,
        get_machine_group,
    )

    return _plant_live_common(
        request=request,
        plant_no=2,
        plant_location="Plant 2",
        data_table="live_data.plant2_data",
        state_obj=PLANT2_EXACT_REQUIREMENT_STATE,
        topic_mapping=TOPIC_MACHINE_MAPPING,
        get_machine_group_func=get_machine_group,
        group_names=["J1", "J2", "J3", "J4", "J5", "J6", "J7", "J8", "J9"],
    )


def _plant_history_common(
    request, plant_no, plant_location, data_table, lunch_start_tuple, lunch_end_tuple
):
    try:
        import pytz
        from datetime import datetime, timedelta, time

        request_plant_no = int(request.GET.get("plant_no", plant_no))
        # Force correct endpoint plant no; request param should not switch tables.
        request_plant_no = plant_no

        machine_no = str(request.GET.get("machine_no", "")).strip()
        date_str = request.GET.get("date", "").strip()
        shift_param = str(request.GET.get("shift", "A")).strip().upper()

        ist_tz = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.now(ist_tz)

        if not date_str:
            date_str = now_ist.strftime("%Y-%m-%d")
        if not machine_no:
            return Response(
                {"success": False, "error": "machine_no is required"}, status=400
            )

        target_date = datetime.strptime(date_str, "%Y-%m-%d").date()

        def localize_ist(dt):
            if dt.tzinfo is None:
                return ist_tz.localize(dt)
            return dt.astimezone(ist_tz)

        def to_naive_str(dt):
            return (
                localize_ist(dt)
                .replace(tzinfo=None, microsecond=0)
                .strftime("%Y-%m-%d %H:%M:%S")
            )

        def title_time(dt):
            return localize_ist(dt).strftime("%I:%M %p")

        def system_time(dt):
            return localize_ist(dt).strftime("%Y-%m-%d %H:%M:%S")

        def get_shift_window(date_obj, shift_name):
            """
            Shift A = 08:30 AM -> 08:00 PM
            Shift B = 08:30 PM -> next day 08:00 AM
            """

            shift_name = (shift_name or "A").upper()

            if shift_name == "B":

                start = ist_tz.localize(
                    datetime.combine(
                        date_obj,
                        time(20, 30, 0),
                    )
                )

                end = ist_tz.localize(
                    datetime.combine(
                        date_obj + timedelta(days=1),
                        time(8, 0, 0),
                    )
                )

                return start, end, "B"

            if shift_name == "ALL":

                start = ist_tz.localize(
                    datetime.combine(
                        date_obj,
                        time(8, 30, 0),
                    )
                )

                end = ist_tz.localize(
                    datetime.combine(
                        date_obj + timedelta(days=1),
                        time(8, 0, 0),
                    )
                )

                return start, end, "ALL"

            start = ist_tz.localize(
                datetime.combine(
                    date_obj,
                    time(8, 30, 0),
                )
            )

            end = ist_tz.localize(
                datetime.combine(
                    date_obj,
                    time(20, 0, 0),
                )
            )

            return start, end, "A"

        shift_start, shift_end, selected_shift = get_shift_window(
            target_date, shift_param
        )
        effective_end = shift_end
        if shift_start <= now_ist <= shift_end:
            effective_end = min(shift_end, now_ist)

        start_str_naive = to_naive_str(shift_start)
        end_str_naive = to_naive_str(effective_end)
        start_str_tz = localize_ist(shift_start).strftime("%Y-%m-%d %H:%M:%S+05:30")
        end_str_tz = localize_ist(effective_end).strftime("%Y-%m-%d %H:%M:%S+05:30")

        hour_buckets = []
        cursor_time = shift_start
        while cursor_time < effective_end:
            if cursor_time.minute != 0 or cursor_time.second != 0:
                next_time = cursor_time.replace(
                    minute=0, second=0, microsecond=0
                ) + timedelta(hours=1)
            else:
                next_time = cursor_time + timedelta(hours=1)
            if next_time > shift_end:
                next_time = shift_end
            bucket_end = min(next_time, effective_end)
            hour_buckets.append(
                {
                    "bucket_key": to_naive_str(cursor_time),
                    "start": cursor_time,
                    "end": bucket_end,
                    "scheduled_end": next_time,
                    "count": 0,
                    "latest_cumulative": 0,
                    "online_ideal_seconds": 0,
                    "offline_ideal_seconds": 0,
                    "total_ideal_seconds": 0,
                    # Raw intervals. Old duplicate/overlap rows ko
                    # history me double-count hone se bachayenge.
                    "_online_ideal_intervals": [],
                    "_offline_ideal_intervals": [],
                    "ideal_segments": [],
                    "machine_events": [],
                    "on_off_events": [],
                    "tool_changes": [],
                    "shut_height_changes": [],
                }
            )
            cursor_time = next_time

        bucket_by_key = {b["bucket_key"]: b for b in hour_buckets}

        def find_bucket_for_time(dt):
            dt = localize_ist(dt)
            for bucket in hour_buckets:
                if bucket["start"] <= dt < bucket["scheduled_end"]:
                    return bucket
            if hour_buckets and dt == hour_buckets[-1]["scheduled_end"]:
                return hour_buckets[-1]
            return None

        def add_timeline_event(
            events, dt, event_type, title, details, shift="", extra=None
        ):
            dt = localize_ist(dt)
            payload = {
                "timestamp": dt.timestamp(),
                "time": dt.strftime("%I:%M %p"),
                "time_str": dt.strftime("%I:%M %p"),
                "system_time": dt.strftime("%Y-%m-%d %H:%M:%S"),
                "type": event_type,
                "title": title,
                "details": details or "",
                "shift": shift or ("A" if selected_shift == "ALL" else selected_shift),
            }
            if extra:
                payload.update(extra)
            events.append(payload)
            return payload

        events = []
        machine_meta = {
            "customer": "N/A",
            "customer_name": "N/A",
            "model": "N/A",
            "model_name": "N/A",
            "part_name": "N/A",
            "part_number": "N/A",
            "tool_name": "N/A",
            "tool_id": "N/A",
            "epc": "N/A",
            "shut_height": "N/A",
        }

        if shift_start <= now_ist or target_date < now_ist.date():
            add_timeline_event(
                events,
                shift_start,
                "SHIFT_START",
                (
                    f"Shift {selected_shift} Started"
                    if selected_shift != "ALL"
                    else "Production Day Started"
                ),
                f"History window started at {shift_start.strftime('%I:%M %p')}.",
                selected_shift,
            )

        lunch_start = ist_tz.localize(
            datetime.combine(
                target_date, time(lunch_start_tuple[0], lunch_start_tuple[1], 0)
            )
        )
        lunch_end = ist_tz.localize(
            datetime.combine(
                target_date, time(lunch_end_tuple[0], lunch_end_tuple[1], 0)
            )
        )
        if shift_start <= lunch_start < effective_end:
            add_timeline_event(
                events,
                lunch_start,
                "LUNCH_START",
                "Lunch Break Started",
                f"Scheduled lunch break started at {lunch_start.strftime('%I:%M %p')}.",
                "A",
            )
        if shift_start <= lunch_end < effective_end:
            add_timeline_event(
                events,
                lunch_end,
                "LUNCH_END",
                "Lunch Break Ended",
                f"Scheduled lunch break ended at {lunch_end.strftime('%I:%M %p')}.",
                "A",
            )

        if selected_shift == "A" and shift_end <= effective_end:
            add_timeline_event(
                events,
                shift_end,
                "SHIFT_END",
                "Shift A Ended",
                "Shift A ended at 08:00 PM.",
                "A",
            )
        elif selected_shift == "B" and shift_end <= effective_end:
            add_timeline_event(
                events,
                shift_end,
                "SHIFT_END",
                "Shift B Ended",
                "Shift B ended at 08:00 AM.",
                "B",
            )
        elif selected_shift == "ALL":
            shift_a_end = ist_tz.localize(datetime.combine(target_date, time(20, 0, 0)))
            if shift_start <= shift_a_end <= effective_end:
                add_timeline_event(
                    events,
                    shift_a_end,
                    "SHIFT_END",
                    "Shift A Ended",
                    "Shift A ended at 08:00 PM.",
                    "A",
                )

        count_summary = {
            "total_count": 0,
            "first_count_time": None,
            "last_count_time": None,
            "latest_cumulative": 0,
        }
        shift_ideal_summary = {
            "online_ideal_seconds": 0,
            "offline_ideal_seconds": 0,
            "total_ideal_seconds": 0,
            "online_ideal_display": "0 sec",
            "offline_ideal_display": "0 sec",
            "total_ideal_display": "0 sec",
        }

        with connection.cursor() as cursor:
            # 1) Latest tool metadata.
            cursor.execute(
                f"""
                SELECT LOWER(LEFT(TRIM(tool_id::text), 24)) AS clean_tool_id
                FROM {data_table}
                WHERE machine_no = %s
                  AND timestamp >= %s::timestamp WITHOUT TIME ZONE
                  AND timestamp <  %s::timestamp WITHOUT TIME ZONE
                  AND tool_id IS NOT NULL
                  AND LOWER(LEFT(TRIM(tool_id::text), 24)) ~ '^e2[0-9a-f]{{22}}$'
                  AND LOWER(LEFT(TRIM(tool_id::text), 24)) NOT LIKE 'e000%%'
                ORDER BY timestamp DESC
                LIMIT 1
                """,
                [machine_no, start_str_naive, end_str_naive],
            )
            tool_res = cursor.fetchone()
            if tool_res and tool_res[0]:
                tool_id = _normalize_tool_id(tool_res[0])
                if tool_id:
                    machine_meta.update(_tid_payload(tool_id))
                    machine_meta["tool_id"] = tool_id

            # Latest shut height.
            cursor.execute(
                f"""
                SELECT shut_height
                FROM {data_table}
                WHERE machine_no = %s
                  AND timestamp >= %s::timestamp WITHOUT TIME ZONE
                  AND timestamp <  %s::timestamp WITHOUT TIME ZONE
                ORDER BY timestamp DESC
                LIMIT 1
                """,
                [machine_no, start_str_naive, end_str_naive],
            )
            latest_raw_height_res = cursor.fetchone()
            latest_raw_height = (
                latest_raw_height_res[0] if latest_raw_height_res else None
            )
            if _is_failed_shut_height_reading(latest_raw_height):
                machine_meta["shut_height"] = "Failed"
            else:
                cursor.execute(
                    f"""
                    WITH valid_height AS (
                        SELECT
                            timestamp,
                            CASE
                                WHEN TRIM(shut_height::text) ~ '^[0-9]+(\\.[0-9]+)?$'
                                THEN TRIM(shut_height::text)::numeric
                                ELSE NULL
                            END AS height_value
                        FROM {data_table}
                        WHERE machine_no = %s
                          AND timestamp >= %s::timestamp WITHOUT TIME ZONE
                          AND timestamp <  %s::timestamp WITHOUT TIME ZONE
                    )
                    SELECT height_value
                    FROM valid_height
                    WHERE height_value > 10
                    ORDER BY timestamp DESC
                    LIMIT 1
                    """,
                    [machine_no, start_str_naive, end_str_naive],
                )
                height_res = cursor.fetchone()
                if height_res and height_res[0] is not None:
                    machine_meta["shut_height"] = f"{float(height_res[0]):.2f}"

            # 2) Hour-wise production count.
            first_bucket_end = (
                hour_buckets[0]["scheduled_end"] if hour_buckets else effective_end
            )
            first_bucket_start_str = to_naive_str(shift_start)
            first_bucket_end_str = to_naive_str(first_bucket_end)

            cursor.execute(
                f"""
                SELECT
                    CASE
                        WHEN timestamp >= %s::timestamp WITHOUT TIME ZONE
                         AND timestamp <  %s::timestamp WITHOUT TIME ZONE
                        THEN %s::timestamp WITHOUT TIME ZONE
                        ELSE date_trunc('hour', timestamp)
                    END AS bucket_start,
                    COALESCE(SUM(count), 0) AS total_count,
                    COALESCE(MAX(cumulative_count), 0) AS latest_cumulative,
                    MIN(timestamp) AS first_count_time,
                    MAX(timestamp) AS last_count_time
                FROM {data_table}
                WHERE machine_no = %s
                  AND timestamp >= %s::timestamp WITHOUT TIME ZONE
                  AND timestamp <  %s::timestamp WITHOUT TIME ZONE
                GROUP BY bucket_start
                ORDER BY bucket_start ASC
                """,
                [
                    first_bucket_start_str,
                    first_bucket_end_str,
                    first_bucket_start_str,
                    machine_no,
                    start_str_naive,
                    end_str_naive,
                ],
            )
            for (
                bucket_start,
                total_count,
                latest_cumulative,
                first_count_time,
                last_count_time,
            ) in cursor.fetchall():
                bucket_key = bucket_start.strftime("%Y-%m-%d %H:%M:%S")
                bucket = bucket_by_key.get(bucket_key)
                if bucket:
                    bucket["count"] = int(total_count or 0)
                    bucket["latest_cumulative"] = int(latest_cumulative or 0)
                    count_summary["total_count"] += int(total_count or 0)
                    count_summary["latest_cumulative"] = max(
                        count_summary["latest_cumulative"], int(latest_cumulative or 0)
                    )
                    if first_count_time and (
                        not count_summary["first_count_time"]
                        or first_count_time < count_summary["first_count_time"]
                    ):
                        count_summary["first_count_time"] = first_count_time
                    if last_count_time and (
                        not count_summary["last_count_time"]
                        or last_count_time > count_summary["last_count_time"]
                    ):
                        count_summary["last_count_time"] = last_count_time

            # 3) Machine events.
            cursor.execute(
                """
                SELECT event_type, timestamp, shift, details
                FROM live_data."Machine_Event_Logs"
                WHERE plant_no = %s
                  AND machine_no = %s
                  AND timestamp >= %s::timestamp WITH TIME ZONE
                  AND timestamp <  %s::timestamp WITH TIME ZONE
                ORDER BY timestamp ASC
                """,
                [plant_no, machine_no, start_str_tz, end_str_tz],
            )
            machine_event_rows = cursor.fetchall()

            previous_power_row = None

            if plant_no in (1, 2):
                cursor.execute(
                    """
                    SELECT
                        event_type,
                        timestamp
                    FROM live_data."Machine_Event_Logs"
                    WHERE plant_no = %s
                      AND machine_no = %s
                      AND event_type IN ('ON', 'OFF')
                      AND timestamp < %s::timestamp WITH TIME ZONE
                    ORDER BY timestamp DESC
                    LIMIT 1
                    """,
                    [
                        plant_no,
                        machine_no,
                        start_str_tz,
                    ],
                )

                previous_power_row = cursor.fetchone()

                # ==========================================================
                # HISTORY DISPLAY ONLY - NORMALIZE ON/OFF EVENTS
                #
                # IMPORTANT:
                # - Database is NOT changed.
                # - MQTT is NOT changed.
                # - Ideal calculation is NOT changed.
                # - Offline calculation below still uses original
                #   machine_event_rows.
                #
                # We only remove repeated SAME physical states from
                # Machine ON/OFF history display.
                #
                # Example:
                #
                # ON -> ON -> ON -> OFF -> OFF -> ON
                #
                # History should display:
                #
                # ON -> OFF -> ON
                # ==========================================================

                display_machine_event_rows = []

                # State immediately before this history window.
                last_display_power_state = None

                if previous_power_row:

                    previous_type = str(previous_power_row[0] or "").strip().upper()

                    if previous_type in {
                        "ON",
                        "OFF",
                    }:
                        last_display_power_state = previous_type

                for (
                    hist_event_type,
                    hist_event_time,
                    hist_shift,
                    hist_details,
                ) in machine_event_rows:

                    normalized_type = str(hist_event_type or "").strip().upper()

                    # ------------------------------------------------------
                    # ON/OFF:
                    # Keep only a REAL state transition.
                    # ------------------------------------------------------

                    if normalized_type in {
                        "ON",
                        "OFF",
                    }:

                        # Machine already had this state.
                        #
                        # ON -> ON  = not a new start
                        # OFF -> OFF = not a new stop
                        if last_display_power_state == normalized_type:
                            continue

                        last_display_power_state = normalized_type

                    # ------------------------------------------------------
                    # TOOL_CHANGE / SHUT_HEIGHT_CHANGE / others:
                    # Keep exactly as before.
                    # ------------------------------------------------------

                    display_machine_event_rows.append(
                        (
                            hist_event_type,
                            hist_event_time,
                            hist_shift,
                            hist_details,
                        )
                    )

            event_titles = {
                "ON": "Machine Powered ON",
                "OFF": "Machine Offline",
                "SHUT_HEIGHT_CHANGE": "Shut Height Adjusted",
                "TOOL_CHANGE": "Tool ID Changed",
            }
            for (
                event_type,
                ts_obj,
                shift_val,
                details,
            ) in display_machine_event_rows:
                details_text_raw = str(details or "")
                if event_type == "TOOL_CHANGE" and "e000" in details_text_raw.lower():
                    continue
                if event_type == "SHUT_HEIGHT_CHANGE" and (
                    "1.01" in details_text_raw or "0.01" in details_text_raw
                ):
                    continue
                ts_obj = localize_ist(ts_obj)
                title = event_titles.get(
                    event_type, str(event_type).replace("_", " ").title()
                )
                event_tool_id = _extract_tool_id_from_text(details_text_raw)
                event_extra = _tid_payload(event_tool_id) if event_tool_id else {}
                event_payload = add_timeline_event(
                    events,
                    ts_obj,
                    event_type,
                    title,
                    details,
                    shift_val,
                    extra=event_extra if event_extra else None,
                )
                bucket = find_bucket_for_time(ts_obj)
                if bucket:
                    bucket_event = {
                        "type": event_type,
                        "title": title,
                        "time": ts_obj.strftime("%I:%M:%S %p"),
                        "system_time": system_time(ts_obj),
                        "details": details or "",
                        **event_extra,
                    }
                    bucket["machine_events"].append(bucket_event)
                    if event_type in ["ON", "OFF"]:
                        bucket["on_off_events"].append(bucket_event)
                    elif event_type == "TOOL_CHANGE":
                        bucket["tool_changes"].append(bucket_event)
                    elif event_type == "SHUT_HEIGHT_CHANGE":
                        bucket["shut_height_changes"].append(bucket_event)

                        # ==========================================================
                        # ==========================================================
            # FINAL IDEAL HISTORY SOURCE
            #
            # ONLINE + OFFLINE timing both come ONLY from:
            # live_data.ideal_time_segments_reason
            #
            # Machine_Event_Logs is used only for showing
            # ON / OFF / TOOL_CHANGE / SHUT_HEIGHT_CHANGE events.
            #
            # Do NOT calculate OFFLINE duration separately here.
            # ==========================================================
            # 4) Ideal segments.
            ideal_params = [
                plant_location,
                int(machine_no),
                end_str_tz,
                start_str_tz,
            ]

            shift_filter_sql = ""

            # Plant 1 working logic unchanged.
            # Plant 2 history physical time overlap se decide hogi,
            # stored shift field se nahi.
            if selected_shift in ["A", "B"] and plant_no != 2:
                shift_filter_sql = " AND shift = %s"
                ideal_params.append(selected_shift)

            if plant_no in (1, 2):

                # ==========================================================
                # BOTH ONLINE + OFFLINE come from ONE authoritative table.
                #
                # Qualification of complete logical event is done below
                # in Python so short HOUR_CHANGE pieces remain valid only
                # when their complete event reaches 180 sec.
                ideal_mode_filter_sql = """
                    AND UPPER(TRIM(s.ideal_mode))
                        IN ('ONLINE', 'OFFLINE')
                
                    AND s.ideal_time > 0
                
                    AND (
                        -- Normal >= 3 minute physical row
                        s.ideal_time >= 180
                
                        -- Short intermediate piece caused by hour change
                        OR UPPER(
                            TRIM(
                                COALESCE(
                                    s.closed_by,
                                    ''
                                )
                            )
                        ) = 'HOUR_CHANGE'
                
                        -- Short final piece is valid only when it directly
                        -- continues an HOUR_CHANGE piece of SAME mode.
                        OR EXISTS (
                            SELECT 1
                
                            FROM live_data.ideal_time_segments_reason prev
                
                            WHERE
                                prev.plant_location =
                                    s.plant_location
                
                                AND prev.machine_no =
                                    s.machine_no
                
                                AND UPPER(
                                    TRIM(
                                        prev.ideal_mode
                                    )
                                ) =
                                    UPPER(
                                        TRIM(
                                            s.ideal_mode
                                        )
                                    )
                
                                AND prev.ideal_end_at =
                                    s.ideal_start_at
                
                                AND UPPER(
                                    TRIM(
                                        COALESCE(
                                            prev.closed_by,
                                            ''
                                        )
                                    )
                                ) = 'HOUR_CHANGE'
                        )
                    )
                """
            else:
                ideal_mode_filter_sql = """
                    AND (
                        (
                            UPPER(TRIM(s.ideal_mode)) = 'ONLINE'
                            AND s.ideal_time >= 180
                        )
                        OR
                        (
                            UPPER(TRIM(s.ideal_mode)) = 'OFFLINE'
                            AND s.ideal_time > 0
                        )
                    )
                """

            cursor.execute(
                f"""
                SELECT
                    s.id,
                    s.ideal_mode,
                    s.ideal_start_at,
                    s.ideal_end_at,
                    s.ideal_time,
                    s.closed_by,
                    s.reason,
                    s.specific_reason,
                    s.remark,
                    s.shift
                FROM live_data.ideal_time_segments_reason s
                WHERE s.plant_location = %s
                  AND s.machine_no = %s
                  AND s.ideal_start_at <  %s::timestamp WITH TIME ZONE
                  AND s.ideal_end_at   >  %s::timestamp WITH TIME ZONE
                  {ideal_mode_filter_sql}
                  {shift_filter_sql}
                ORDER BY s.ideal_start_at ASC
                """,
                ideal_params,
            )
            # ==========================================================
            # REMOVE EXACT DUPLICATE IDEAL ROWS FROM HISTORY
            #
            # Same:
            # plant + machine + mode + start + end
            # should appear only once.
            #
            # Latest DB ID wins.
            # ==========================================================

            raw_ideal_rows = cursor.fetchall()

            unique_ideal_rows = {}

            for row in raw_ideal_rows:

                (
                    row_id,
                    row_mode,
                    row_start,
                    row_end,
                    row_time,
                    row_closed_by,
                    row_reason,
                    row_specific_reason,
                    row_remark,
                    row_shift,
                ) = row

                if row_start is None or row_end is None:
                    continue

                row_mode_key = str(row_mode or "").strip().upper()

                row_start_key = localize_ist(row_start)

                row_end_key = localize_ist(row_end)

                unique_key = (
                    row_mode_key,
                    row_start_key,
                    row_end_key,
                )

                existing_row = unique_ideal_rows.get(unique_key)

                if existing_row is None or int(row_id) > int(existing_row[0]):
                    unique_ideal_rows[unique_key] = row

            ideal_rows = sorted(
                unique_ideal_rows.values(),
                key=lambda row: (
                    localize_ist(row[2]),
                    int(row[0]),
                ),
            )

            # ==========================================================
            # ==========================================================
            # CURRENT OPEN IDEAL - ONLINE OR OFFLINE
            #
            # One machine can have only ONE current physical Ideal mode.
            #
            # ONLINE:
            #     machine signal ON but no count
            #
            # OFFLINE:
            #     machine signal lost / machine OFF
            #
            # Latest OPEN DB row is treated as current state.
            # ==========================================================

            if plant_no in (1, 2) and target_date == now_ist.date():

                # ==========================================================
                # CURRENT OPEN IDEAL QUERY PARAMS
                #
                # Plant 1:
                #   Existing working behaviour unchanged.
                #
                # Plant 2:
                #   Current open OFFLINE tail can begin at previous
                #   hour boundary:
                #
                #       08:00 -> NULL
                #
                #   while Shift A history begins:
                #
                #       08:30
                #
                #   So allow one-hour lookback and decide displayed
                #   duration later by clipping to shift_start.
                # ==========================================================

                if plant_no == 2:

                    plant2_open_lookup_start = shift_start - timedelta(hours=1)

                    plant2_open_lookup_start_str = localize_ist(
                        plant2_open_lookup_start
                    ).strftime("%Y-%m-%d %H:%M:%S+05:30")

                    open_ideal_params = [
                        plant_location,
                        int(machine_no),
                        end_str_tz,
                        plant2_open_lookup_start_str,
                    ]

                    # Do NOT use stored shift for Plant 2 current OPEN event.
                    open_ideal_shift_sql = ""

                else:

                    # Plant 1 - KEEP EXISTING WORKING LOGIC
                    open_ideal_params = [
                        plant_location,
                        int(machine_no),
                        end_str_tz,
                        start_str_tz,
                    ]

                    open_ideal_shift_sql = ""

                    if selected_shift in ["A", "B"]:

                        open_ideal_shift_sql = " AND s.shift = %s "

                        open_ideal_params.append(selected_shift)

                cursor.execute(
                    f"""
                    SELECT
                        s.id,
                        s.ideal_mode,
                        s.ideal_start_at,
                        s.reason,
                        s.specific_reason,
                        s.remark,
                        s.shift
            
                    FROM live_data.ideal_time_segments_reason s
            
                    WHERE
                        s.plant_location = %s
            
                        AND s.machine_no = %s
            
                        AND UPPER(
                            TRIM(s.ideal_mode)
                        ) IN (
                            'ONLINE',
                            'OFFLINE'
                        )
            
                        AND s.ideal_end_at IS NULL
            
                        AND s.ideal_start_at
                            < %s::timestamp WITH TIME ZONE
            
                        AND (
                            UPPER(TRIM(s.ideal_mode)) = 'OFFLINE'
                            OR s.ideal_start_at >= %s::timestamp WITH TIME ZONE
                        )
            
                        {open_ideal_shift_sql}
            
                    ORDER BY
                        s.ideal_start_at DESC,
                        s.id DESC
            
                    LIMIT 1
                    """,
                    open_ideal_params,
                )

                current_open_ideal = cursor.fetchone()

                if current_open_ideal:

                    (
                        open_ideal_id,
                        open_ideal_mode,
                        open_ideal_start,
                        open_ideal_reason,
                        open_ideal_specific_reason,
                        open_ideal_remark,
                        open_ideal_shift,
                    ) = current_open_ideal

                    open_ideal_mode = str(open_ideal_mode or "").strip().upper()

                    open_ideal_start = localize_ist(open_ideal_start)

                    # ==========================================================
                    # HISTORY DISPLAY START
                    #
                    # Plant 2 OPEN event previous hour / previous shift se
                    # start hua ho sakta hai.
                    #
                    # Example:
                    # DB      = 08:00 -> CURRENT
                    # Shift A = 08:30 -> CURRENT
                    #
                    # History me only 08:30 onward count/show karna hai.
                    # ==========================================================

                    history_open_start = open_ideal_start

                    if plant_no in (1, 2):
                        history_open_start = max(
                            open_ideal_start,
                            shift_start,
                        )

                    # ==================================================
                    # FIND ORIGINAL LOGICAL EVENT START
                    #
                    # Example:
                    #
                    # 02:58 -> 03:00 HOUR_CHANGE
                    # 03:00 -> NOW   OPEN
                    #
                    # Complete event starts from 02:58.
                    # ==================================================

                    logical_start = open_ideal_start

                    while True:

                        previous_candidates = [
                            row
                            for row in ideal_rows
                            if (
                                str(row[1] or "").strip().upper() == open_ideal_mode
                                and row[3] is not None
                                and localize_ist(row[3]) == logical_start
                                and str(row[5] or "").strip().upper() == "HOUR_CHANGE"
                            )
                        ]

                        if not previous_candidates:
                            break

                        previous_row = max(
                            previous_candidates,
                            key=lambda row: int(row[0]),
                        )

                        previous_start = localize_ist(previous_row[2])

                        if previous_start >= logical_start:
                            break

                        logical_start = previous_start

                    logical_event_seconds = max(
                        0,
                        int((effective_end - logical_start).total_seconds()),
                    )

                    current_piece_seconds = max(
                        0,
                        int((effective_end - history_open_start).total_seconds()),
                    )

                    # ==================================================
                    # THRESHOLD
                    #
                    # BOTH ONLINE + OFFLINE use 180-second threshold.
                    #
                    # But if current piece itself is short because an
                    # already-qualified event crossed the hour,
                    # logical_event_seconds keeps it valid.
                    # ==================================================

                    show_current_ideal = logical_event_seconds >= 180

                    if show_current_ideal and current_piece_seconds > 0:

                        ideal_rows.append(
                            (
                                open_ideal_id,
                                open_ideal_mode,
                                # Plant 2 ke liye selected history shift ke andar clip.
                                history_open_start,
                                effective_end,
                                current_piece_seconds,
                                "CURRENT",
                                (
                                    open_ideal_reason
                                    or (
                                        "Machine Off"
                                        if open_ideal_mode == "OFFLINE"
                                        else "Uncategorized"
                                    )
                                ),
                                (
                                    open_ideal_specific_reason
                                    or (
                                        "Machine offline / no signal"
                                        if open_ideal_mode == "OFFLINE"
                                        else "Reason Not Provided"
                                    )
                                ),
                                open_ideal_remark or "",
                                (
                                    selected_shift
                                    if (plant_no == 2 and selected_shift in ["A", "B"])
                                    else open_ideal_shift
                                ),
                            )
                        )

            for row in ideal_rows:
                (
                    ideal_id,
                    ideal_mode,
                    ideal_start_at,
                    ideal_end_at,
                    ideal_time,
                    closed_by,
                    reason,
                    specific_reason,
                    remark,
                    shift_val,
                ) = row
                ideal_start_at = localize_ist(ideal_start_at)
                ideal_end_at = localize_ist(ideal_end_at)
                ideal_mode = str(ideal_mode or "").upper()
                ideal_time = int(ideal_time or 0)
                segment_payload = {
                    "id": ideal_id,
                    "mode": ideal_mode,
                    "start_time": ideal_start_at.strftime("%I:%M:%S %p"),
                    "end_time": ideal_end_at.strftime("%I:%M:%S %p"),
                    "start_system_time": system_time(ideal_start_at),
                    "end_system_time": system_time(ideal_end_at),
                    "duration_seconds": ideal_time,
                    "duration_display": _seconds_to_display(ideal_time),
                    "closed_by": closed_by,
                    "reason": reason or "Uncategorized",
                    "specific_reason": specific_reason or "Reason Not Provided",
                    "remark": remark or "",
                    "shift": shift_val,
                }
                title = "Online Ideal" if ideal_mode == "ONLINE" else "Offline Ideal"
                details = f"{title}: {segment_payload['duration_display']} ({segment_payload['start_time']} - {segment_payload['end_time']}). Reason: {segment_payload['reason']} / {segment_payload['specific_reason']}"
                add_timeline_event(
                    events,
                    ideal_start_at,
                    f"IDEAL_{ideal_mode}",
                    title,
                    details,
                    shift_val,
                    extra={"ideal_segment": segment_payload},
                )

                for bucket in hour_buckets:
                    overlap_start = max(ideal_start_at, bucket["start"])
                    overlap_end = min(
                        ideal_end_at, bucket["scheduled_end"], effective_end
                    )
                    if overlap_end <= overlap_start:
                        continue
                    overlap_seconds = int((overlap_end - overlap_start).total_seconds())
                    if overlap_seconds <= 0:
                        continue
                    bucket_segment = dict(segment_payload)

                    # IMPORTANT:
                    # Full DB event ka time nahi.
                    # Sirf current hour ke andar valid/clipped time.
                    bucket_segment["start_time"] = overlap_start.strftime("%I:%M:%S %p")

                    bucket_segment["end_time"] = overlap_end.strftime("%I:%M:%S %p")

                    bucket_segment["start_system_time"] = system_time(overlap_start)

                    bucket_segment["end_system_time"] = system_time(overlap_end)

                    bucket_segment["duration_seconds"] = overlap_seconds

                    bucket_segment["duration_display"] = _seconds_to_display(
                        overlap_seconds
                    )

                    bucket_segment["bucket_overlap_seconds"] = overlap_seconds

                    bucket_segment["bucket_overlap_display"] = _seconds_to_display(
                        overlap_seconds
                    )

                    # Internal use only
                    bucket_segment["_overlap_start_dt"] = overlap_start
                    bucket_segment["_overlap_end_dt"] = overlap_end

                    bucket["ideal_segments"].append(bucket_segment)

                    if ideal_mode == "ONLINE":
                        bucket["_online_ideal_intervals"].append(
                            (
                                overlap_start,
                                overlap_end,
                            )
                        )

                    elif ideal_mode == "OFFLINE":
                        bucket["_offline_ideal_intervals"].append(
                            (
                                overlap_start,
                                overlap_end,
                            )
                        )
                # ==========================================================

        def merge_time_intervals(intervals):
            """
            Same mode ke overlapping/duplicate intervals ko
            ONE physical time range banata hai.

            Example:

                09:00 -> 10:00
                09:00 -> 10:00
                08:30 -> 10:44

            Bucket 09:00-10:00 me result:
                09:00 -> 10:00

            Duration = 3600 sec, NOT 7200 sec.
            """

            if not intervals:
                return []

            clean_intervals = sorted(
                [
                    (start, end)
                    for start, end in intervals
                    if start is not None and end is not None and end > start
                ],
                key=lambda item: item[0],
            )

            if not clean_intervals:
                return []

            merged = [
                [
                    clean_intervals[0][0],
                    clean_intervals[0][1],
                ]
            ]

            for start, end in clean_intervals[1:]:

                last_start, last_end = merged[-1]

                if start <= last_end:

                    if end > last_end:
                        merged[-1][1] = end

                else:
                    merged.append([start, end])

            return [(start, end) for start, end in merged]

        def subtract_time_intervals(
            base_intervals,
            blocked_intervals,
        ):

            base_intervals = merge_time_intervals(base_intervals)

            blocked_intervals = merge_time_intervals(blocked_intervals)

            result = []

            for base_start, base_end in base_intervals:

                pieces = [
                    (
                        base_start,
                        base_end,
                    )
                ]

                for block_start, block_end in blocked_intervals:

                    new_pieces = []

                    for piece_start, piece_end in pieces:

                        if block_end <= piece_start or block_start >= piece_end:
                            new_pieces.append(
                                (
                                    piece_start,
                                    piece_end,
                                )
                            )
                            continue

                        if piece_start < block_start:
                            new_pieces.append(
                                (
                                    piece_start,
                                    block_start,
                                )
                            )

                        if block_end < piece_end:
                            new_pieces.append(
                                (
                                    block_end,
                                    piece_end,
                                )
                            )

                    pieces = new_pieces

                result.extend(pieces)

            return result

        def total_interval_seconds(intervals):

            return sum(
                max(
                    0,
                    int((end - start).total_seconds()),
                )
                for start, end in intervals
            )

        hourly_summary = []

        for bucket in hour_buckets:

            # ======================================================
            # REMOVE DUPLICATE / OVERLAPPING PHYSICAL TIME
            # ======================================================

            merged_offline = merge_time_intervals(bucket["_offline_ideal_intervals"])

            merged_online = merge_time_intervals(bucket["_online_ideal_intervals"])

            # ======================================================
            # FINAL OFFLINE SANITY CHECK
            #
            # FULL-HOUR OFFLINE is allowed ONLY when:
            # machine really remained OFFLINE for whole bucket.
            #
            # If production exists in that hour,
            # full-hour OFFLINE is physically impossible.
            # ======================================================

            bucket_effective_end = min(
                bucket["scheduled_end"],
                effective_end,
            )

            bucket_capacity_seconds = max(
                0,
                int((bucket_effective_end - bucket["start"]).total_seconds()),
            )

            offline_seconds_before_guard = total_interval_seconds(merged_offline)

            is_full_bucket_offline = (
                bucket_capacity_seconds > 0
                and offline_seconds_before_guard >= bucket_capacity_seconds - 1
            )

            if (
                plant_no in (1, 2)
                and int(bucket["count"] or 0) > 0
                and is_full_bucket_offline
            ):

                # Production happened in this hour.
                # Therefore FULL-hour OFFLINE is invalid.
                merged_offline = []

                # Remove fake full-hour OFFLINE card also.
                bucket["ideal_segments"] = [
                    seg
                    for seg in bucket["ideal_segments"]
                    if str(seg.get("mode") or "").upper() != "OFFLINE"
                ]

            if plant_no in (1, 2):

                # A machine cannot physically be OFFLINE
                # and ONLINE-IDLE at the same second.
                merged_online = subtract_time_intervals(
                    merged_online,
                    merged_offline,
                )

            bucket["online_ideal_seconds"] = total_interval_seconds(merged_online)

            bucket["offline_ideal_seconds"] = total_interval_seconds(merged_offline)

            # Shift total bhi CLEAN bucket totals se hi बनेगा.
            shift_ideal_summary["online_ideal_seconds"] += bucket[
                "online_ideal_seconds"
            ]

            shift_ideal_summary["offline_ideal_seconds"] += bucket[
                "offline_ideal_seconds"
            ]

            bucket["total_ideal_seconds"] = int(
                bucket["online_ideal_seconds"] + bucket["offline_ideal_seconds"]
            )

            normalized_segments = []

            # ======================================================
            # ONLINE CARDS
            # ======================================================

            online_source_segments = [
                seg
                for seg in bucket["ideal_segments"]
                if str(seg.get("mode") or "").upper() == "ONLINE"
            ]

            for (
                range_start,
                range_end,
            ) in merged_online:

                representative = (
                    online_source_segments[0] if online_source_segments else {}
                )

                duration_seconds = int((range_end - range_start).total_seconds())

                if duration_seconds <= 0:
                    continue

                normalized = dict(representative)

                normalized["mode"] = "ONLINE"

                normalized["start_time"] = range_start.strftime("%I:%M:%S %p")

                normalized["end_time"] = range_end.strftime("%I:%M:%S %p")

                normalized["start_system_time"] = system_time(range_start)

                normalized["end_system_time"] = system_time(range_end)

                normalized["duration_seconds"] = duration_seconds

                normalized["duration_display"] = _seconds_to_display(duration_seconds)

                normalized["bucket_overlap_seconds"] = duration_seconds

                normalized["bucket_overlap_display"] = _seconds_to_display(
                    duration_seconds
                )

                normalized.pop(
                    "_overlap_start_dt",
                    None,
                )

                normalized.pop(
                    "_overlap_end_dt",
                    None,
                )

                normalized_segments.append(normalized)

            # ======================================================

            #
            # Therefore duplicate/overlapping DB rows do not create
            # duplicate visual History cards.
            # ======================================================

            offline_source_segments = [
                seg
                for seg in bucket["ideal_segments"]
                if str(seg.get("mode") or "").upper() == "OFFLINE"
            ]

            for (
                range_start,
                range_end,
            ) in merged_offline:

                representative = (
                    offline_source_segments[0] if offline_source_segments else {}
                )

                duration_seconds = int((range_end - range_start).total_seconds())

                if duration_seconds <= 0:
                    continue

                normalized = dict(representative)

                normalized["mode"] = "OFFLINE"

                normalized["start_time"] = range_start.strftime("%I:%M:%S %p")

                normalized["end_time"] = range_end.strftime("%I:%M:%S %p")

                normalized["start_system_time"] = system_time(range_start)

                normalized["end_system_time"] = system_time(range_end)

                normalized["duration_seconds"] = duration_seconds

                normalized["duration_display"] = _seconds_to_display(duration_seconds)

                normalized["bucket_overlap_seconds"] = duration_seconds

                normalized["bucket_overlap_display"] = _seconds_to_display(
                    duration_seconds
                )

                normalized.pop(
                    "_overlap_start_dt",
                    None,
                )

                normalized.pop(
                    "_overlap_end_dt",
                    None,
                )

                normalized_segments.append(normalized)

            normalized_segments.sort(
                key=lambda seg: (
                    seg.get("start_system_time", ""),
                    seg.get(
                        "mode",
                        "",
                    ),
                )
            )

            bucket["ideal_segments"] = normalized_segments

            # Internal arrays response JSON me nahi bhejne.
            bucket.pop(
                "_online_ideal_intervals",
                None,
            )

            bucket.pop(
                "_offline_ideal_intervals",
                None,
            )

            bucket["online_ideal_display"] = _seconds_to_display(
                bucket["online_ideal_seconds"]
            )
            bucket["offline_ideal_display"] = _seconds_to_display(
                bucket["offline_ideal_seconds"]
            )
            bucket["total_ideal_display"] = _seconds_to_display(
                bucket["total_ideal_seconds"]
            )
            bucket["tool_change_count"] = len(bucket["tool_changes"])
            bucket["shut_height_change_count"] = len(bucket["shut_height_changes"])
            bucket["on_off_event_count"] = len(bucket["on_off_events"])

            summary_details = f"Production: {bucket['count']} pieces."
            if bucket["online_ideal_seconds"] > 0:
                summary_details += f" | Online ideal: {bucket['online_ideal_display']}."
            if bucket["offline_ideal_seconds"] > 0:
                summary_details += (
                    f" | Offline ideal: {bucket['offline_ideal_display']}."
                )
            if bucket["shut_height_change_count"] > 0:
                summary_details += f" | Shut height changed {bucket['shut_height_change_count']} time(s)."
            if bucket["tool_change_count"] > 0:
                summary_details += (
                    f" | Tool changed {bucket['tool_change_count']} time(s)."
                )

            hour_payload = {
                "bucket_start": system_time(bucket["start"]),
                "bucket_end": system_time(bucket["scheduled_end"]),
                "bucket_start_display": title_time(bucket["start"]),
                "bucket_end_display": title_time(bucket["scheduled_end"]),
                "count": int(bucket["count"]),
                "latest_cumulative": int(bucket["latest_cumulative"]),
                "online_ideal_seconds": int(bucket["online_ideal_seconds"]),
                "offline_ideal_seconds": int(bucket["offline_ideal_seconds"]),
                "total_ideal_seconds": int(bucket["total_ideal_seconds"]),
                "online_ideal_display": bucket["online_ideal_display"],
                "offline_ideal_display": bucket["offline_ideal_display"],
                "total_ideal_display": bucket["total_ideal_display"],
                "ideal_segments": bucket["ideal_segments"],
                "machine_events": bucket["machine_events"],
                "on_off_events": bucket["on_off_events"],
                "tool_changes": bucket["tool_changes"],
                "shut_height_changes": bucket["shut_height_changes"],
                "tool_change_count": bucket["tool_change_count"],
                "shut_height_change_count": bucket["shut_height_change_count"],
                "on_off_event_count": bucket["on_off_event_count"],
                "details": summary_details,
            }
            hourly_summary.append(hour_payload)
            add_timeline_event(
                events,
                bucket["scheduled_end"] - timedelta(seconds=1),
                "HOUR_SUMMARY",
                f"Hourly Summary ({title_time(bucket['start'])} - {title_time(bucket['scheduled_end'])})",
                summary_details,
                selected_shift,
                extra=hour_payload,
            )

        # ======================================================
        # HISTORY CARDS:
        # Full old DB rows ki jagah current bucket ke
        # merged physical ranges show karo.
        # ======================================================

        shift_ideal_summary["total_ideal_seconds"] = int(
            shift_ideal_summary["online_ideal_seconds"]
            + shift_ideal_summary["offline_ideal_seconds"]
        )
        shift_ideal_summary["online_ideal_display"] = _seconds_to_display(
            shift_ideal_summary["online_ideal_seconds"]
        )
        shift_ideal_summary["offline_ideal_display"] = _seconds_to_display(
            shift_ideal_summary["offline_ideal_seconds"]
        )
        shift_ideal_summary["total_ideal_display"] = _seconds_to_display(
            shift_ideal_summary["total_ideal_seconds"]
        )

        if count_summary["first_count_time"]:
            count_summary["first_count_time"] = system_time(
                count_summary["first_count_time"]
            )
        if count_summary["last_count_time"]:
            count_summary["last_count_time"] = system_time(
                count_summary["last_count_time"]
            )

        events.sort(key=lambda x: x["timestamp"])

        response_data = {
            "success": True,
            "plant_no": request_plant_no,
            "machine_no": machine_no,
            "date": date_str,
            "shift": selected_shift,
            "shift_start": system_time(shift_start),
            "shift_end": system_time(shift_end),
            "effective_end": system_time(effective_end),
            "machine_meta": machine_meta,
            "schedule": {
                "lunch_start": f"{lunch_start.strftime('%I:%M %p')}",
                "lunch_end": f"{lunch_end.strftime('%I:%M %p')}",
                "shift_a_start": "08:30 AM",
                "shift_a_end": "08:00 PM",
                "shift_b_start": "08:30 PM",
                "shift_b_end": "08:00 AM",
            },
            "summary": {
                "production": count_summary,
                "ideal": shift_ideal_summary,
                "total_hours": len(hourly_summary),
                "total_events": len(events),
            },
            "hourly_summary": hourly_summary,
            "events": events,
            "total_events": len(events),
        }
        response = Response(response_data)
        response["Cache-Control"] = "no-cache, no-store, must-revalidate, max-age=0"
        response["Pragma"] = "no-cache"
        response["Expires"] = "0"
        return response
    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response(
            {"success": False, "error": str(e), "events": [], "hourly_summary": []},
            status=500,
        )


@never_cache
@api_view(["GET"])
def get_plant1_machine_history(request):
    return _plant_history_common(
        request=request,
        plant_no=1,
        plant_location="Plant 1",
        data_table="live_data.plant1_data",
        lunch_start_tuple=(12, 45),
        lunch_end_tuple=(13, 15),
    )


@never_cache
@api_view(["GET"])
def get_machine_history(request):
    return _plant_history_common(
        request=request,
        plant_no=2,
        plant_location="Plant 2",
        data_table="live_data.plant2_data",
        lunch_start_tuple=(12, 15),
        lunch_end_tuple=(12, 45),
    )


@never_cache
@api_view(["POST"])
def save_hourly_snapshot(request):
    """
    ✅ FIXED - Use HOURLY_DATA_SAVER for idle_time (NOT StrictIdlePolicy)
    """
    try:
        from apps.mqtt.simple_plant2 import (
            EXACT_REQUIREMENT_STATE as PLANT2_STATE,
            TOPIC_MACHINE_MAPPING,
        )
        from apps.data_storage.hourly_data_saver import HOURLY_DATA_SAVER
        from django.db import connection
        import pytz
        from datetime import datetime, timedelta

        ist_tz = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.now(ist_tz)
        current_hour = now_ist.replace(minute=0, second=0, microsecond=0)

        # Get all machines
        all_machines = set()
        for machines_list in TOPIC_MACHINE_MAPPING.values():
            all_machines.update(machines_list)

        saved_count = 0

        print(f"\n🔥 FRONTEND SAVE REQUEST at {now_ist.strftime('%H:%M:%S')}")

        for machine_no in sorted(all_machines):
            try:
                with PLANT2_STATE.lock:
                    # ✅ GET IDLE FROM HOURLY_DATA_SAVER (NOT StrictIdlePolicy!)
                    hourly_snapshot = HOURLY_DATA_SAVER.get_machine_snapshot(machine_no)
                    idle_time = hourly_snapshot.get("idle_total_minutes", 0)

                    # Get other data
                    hour_count = PLANT2_STATE.current_hour_counts.get(machine_no, 0)
                    tool_id = PLANT2_STATE.previous_tool_id.get(machine_no, "UNKNOWN")
                    shut_height = PLANT2_STATE.previous_shut_height.get(machine_no, 0.0)

                    # Get timestamp
                    first_count_time = PLANT2_STATE.hour_first_count_time.get(
                        machine_no
                    )
                    if first_count_time:
                        save_timestamp = first_count_time
                    elif machine_no in PLANT2_STATE.machine_on_since:
                        save_timestamp = PLANT2_STATE.machine_on_since[machine_no]
                    else:
                        save_timestamp = current_hour

                    # ✅ Direct database insert
                    naive_timestamp = save_timestamp.replace(tzinfo=None, microsecond=0)
                    db_shut_height = (
                        0.0
                        if isinstance(shut_height, str)
                        else float(shut_height) if shut_height else 0.0
                    )

                    with connection.cursor() as cursor:
                        cursor.execute(
                            """
                            INSERT INTO Plant2_data 
                            (timestamp, tool_id, machine_no, count, cumulative_count, tpm, idle_time, shut_height, shift)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                            [
                                naive_timestamp,
                                str(tool_id),
                                str(machine_no),
                                hour_count,
                                PLANT2_STATE.shift_cumulative.get((machine_no, "A"), 0),
                                0,
                                idle_time,  # ✅ FROM HOURLY_DATA_SAVER
                                db_shut_height,
                                "A",
                            ],
                        )

                    saved_count += 1
                    if idle_time > 0:
                        print(
                            f"  ✅ M{machine_no}: count={hour_count}, idle={idle_time}min ✓"
                        )

            except Exception as db_err:
                print(f"  ❌ M{machine_no}: {db_err}")

        # Reset
        with PLANT2_STATE.lock:
            for machine_no in all_machines:
                current_count = PLANT2_STATE.current_hour_counts.get(machine_no, 0)
                PLANT2_STATE.last_hour_counts[machine_no] = current_count
                PLANT2_STATE.current_hour_counts[machine_no] = 0
                PLANT2_STATE.current_hours[machine_no] = current_hour.hour

                if machine_no in PLANT2_STATE.hour_first_count_time:
                    del PLANT2_STATE.hour_first_count_time[machine_no]

        print(f"✅ Saved {saved_count} machines\n")

        return Response({"success": True, "saved_count": saved_count})

    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback

        traceback.print_exc()
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def get_machine_changes_from_db(request):
    """Get tool/height changes from DATABASE - TODAY + CURRENT SHIFT"""
    try:
        from django.db import connection
        from datetime import datetime, date, time as dt_time
        import pytz

        # Use the requested plant's live table. Keep table names on a fixed
        # allowlist because identifiers cannot be passed as SQL parameters.
        try:
            plant_no = int(request.GET.get("plant_no", 2))
        except (TypeError, ValueError):
            return Response({"success": False, "error": "Invalid plant_no"}, status=400)

        data_table = {
            1: "live_data.plant1_data",
            2: "live_data.plant2_data",
        }.get(plant_no)
        if not data_table:
            return Response({"success": False, "error": "Invalid plant_no"}, status=400)

        machine_no = request.GET.get("machine_no", None)

        # Current date and shift
        ist_tz = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.now(ist_tz)
        today = now_ist.date()

        # Shift times
        shift_A_start = dt_time(8, 30)
        shift_A_end = dt_time(20, 0)
        current_time = now_ist.time()
        current_shift = "A" if shift_A_start <= current_time < shift_A_end else "B"

        # Restrict timestamp with a half-open day range so PostgreSQL can use
        # the plant table's timestamp index. Filter by machine before LAG so a
        # machine-card click does not window over every machine's shift data.
        from datetime import timedelta

        day_start = datetime.combine(today, dt_time.min)
        day_end = day_start + timedelta(days=1)
        machine_filter = " AND machine_no = %s" if machine_no else ""
        query = """
            WITH change_detection AS (
                SELECT 
                    machine_no,
                    timestamp,
                    tool_id,
                    shut_height,
                    shift,
                    LAG(tool_id) OVER (PARTITION BY machine_no ORDER BY timestamp) as prev_tool_id,
                    LAG(shut_height) OVER (PARTITION BY machine_no ORDER BY timestamp) as prev_shut_height
                FROM {data_table}
                WHERE timestamp >= %s
                  AND timestamp < %s
                  AND shift = %s
                  {machine_filter}
        """

        query = query.format(
            data_table=data_table,
            machine_filter=machine_filter,
        )
        params = [day_start, day_end, current_shift]
        if machine_no:
            params.append(machine_no)

        query += """
            )
            SELECT 
                machine_no,
                timestamp,
                tool_id,
                shut_height,
                prev_tool_id,
                prev_shut_height
            FROM change_detection
            WHERE (tool_id != prev_tool_id OR ABS(shut_height - prev_shut_height) > 10)
              AND prev_tool_id IS NOT NULL
            ORDER BY timestamp DESC
            LIMIT 50
        """

        # Execute query
        with connection.cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()

        # Format results
        changes = []
        for idx, row in enumerate(rows, 1):
            m_no, ts, tool, height, prev_tool, prev_height = row

            messages = []
            tool_changed = tool != prev_tool
            height_changed = abs(height - prev_height) > 10

            if tool_changed:
                messages.append("Tool ID changed")

            if height_changed:
                messages.append(f"Shut Height: {prev_height:.2f} → {height:.2f}")

            changes.append(
                {
                    "id": idx,
                    "machine_no": int(m_no),
                    "time": ts.strftime("%H:%M:%S"),
                    "timestamp": ts.isoformat(),
                    "message": " & ".join(messages),
                    "tool_changed": tool_changed,
                    "height_changed": height_changed,
                    "old_tool": (
                        str(prev_tool)[:12] + "..."
                        if len(str(prev_tool)) > 12
                        else str(prev_tool)
                    ),
                    "new_tool": (
                        str(tool)[:12] + "..." if len(str(tool)) > 12 else str(tool)
                    ),
                    "old_height": float(prev_height),
                    "new_height": float(height),
                }
            )

        return Response(
            {
                "success": True,
                "changes": changes,
                "total": len(changes),
                "date": str(today),
                "shift": current_shift,
                "message": f"{len(changes)} changes in Shift {current_shift} today (from database)",
            }
        )

    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response({"success": False, "error": str(e), "changes": []}, status=500)


# backend/api/views.py


@never_cache
@api_view(["GET"])
def test_direct_query(request):
    """Direct test of tid_map query"""

    test_tool_id = "e2004714e7b0682188780110"  # Machine 20

    print(f"\n{'='*60}")
    print(f"🧪 DIRECT TEST: Querying tid_map")
    print(f"{'='*60}")

    try:
        from django.db import connection

        with connection.cursor() as cursor:
            # Test 1: Direct query
            print(f"\n1️⃣ Testing exact match for: {test_tool_id}")
            cursor.execute(
                """
                SELECT 
                    customer,
                    model,
                    part_name,
                    tool_name,
                    epc,
                    part_number,
                    tpm
                FROM public.tid_map
                WHERE epc = %s
                LIMIT 1
            """,
                [test_tool_id],
            )

            result = cursor.fetchone()

            if result:
                print(f"✅ SUCCESS! Found:")
                print(f"   Customer: {result[0]}")
                print(f"   Model: {result[1]}")
                print(f"   Part Name: {result[2]}")
                print(f"   Tool Name: {result[3]}")
                print(f"   EPC: {result[4]}")
                print(f"   Part Number: {result[5]}")
                print(f"   TPM: {result[6]}")

                response_data = {
                    "success": True,
                    "query_worked": True,
                    "result": {
                        "customer": result[0],
                        "model": result[1],
                        "part_name": result[2],
                        "tool_name": result[3],
                        "epc": result[4],
                        "part_number": result[5],
                        "tpm": result[6],
                    },
                }
            else:
                print(f"❌ NOT FOUND!")

                # Test 2: Check if table has data
                cursor.execute("SELECT COUNT(*) FROM public.tid_map")
                count = cursor.fetchone()[0]
                print(f"\n2️⃣ Total rows in tid_map: {count}")

                # Test 3: Show sample EPCs
                cursor.execute("SELECT epc FROM public.tid_map LIMIT 5")
                samples = cursor.fetchall()
                print(f"\n3️⃣ Sample EPCs in table:")
                for s in samples:
                    print(f"   - {s[0]}")

                response_data = {
                    "success": False,
                    "query_worked": True,
                    "result": None,
                    "total_rows": count,
                    "sample_epcs": [s[0] for s in samples],
                }

        print(f"{'='*60}\n")
        return Response(response_data)

    except Exception as e:
        print(f"❌ ERROR: {e}")
        import traceback

        traceback.print_exc()

        return Response(
            {"success": False, "query_worked": False, "error": str(e)}, status=500
        )


@never_cache
@api_view(["GET"])
def machine_production_data(request):
    """ENHANCED Machine Production API with Smart Filtering"""
    try:
        # Get filters
        selected_date = request.GET.get("date", datetime.now().strftime("%Y-%m-%d"))
        selected_plant = request.GET.get("plant", "plant1_data")
        selected_shift = request.GET.get("shift", "")
        selected_machine = request.GET.get("machine", "")
        start_hour = request.GET.get("start_hour", "")
        end_hour = request.GET.get("end_hour", "")

        print(f"🔧 Enhanced API Parameters:")
        print(f"   Date: {selected_date}")
        print(f"   Plant: {selected_plant}")
        print(f"   Machine: '{selected_machine}'")
        print(f"   Time: {start_hour}-{end_hour}")

        with connection.cursor() as cursor:
            # 🔥 SMART PRODUCTION CALCULATION
            if start_hour and end_hour:
                # Hour-specific production (count only)
                production_field = "SUM(count) as production_count"
                calculation_note = "Hour-specific count only"
            else:
                # Full day production (better logic)
                production_field = """
                    CASE 
                        WHEN MAX(cumulative_count) IS NOT NULL AND MAX(cumulative_count) > 0 
                        THEN MAX(cumulative_count)
                        ELSE SUM(CASE WHEN count IS NOT NULL THEN count ELSE 0 END)
                    END as production_count
                """
                calculation_note = "MAX(cumulative_count) OR SUM(count)"

            # Build query
            base_query = f"""
                SELECT 
                    machine_no,
                    COUNT(*) as total_entries,
                    {production_field},
                    MIN(timestamp) as first_entry,
                    MAX(timestamp) as last_entry,
                    STRING_AGG(DISTINCT shift, ', ') as shifts_worked
                FROM {selected_plant}
                WHERE DATE(timestamp) = %s
            """

            params = [selected_date]

            # Machine filter
            if selected_machine and selected_machine.strip():
                print(f"🔥 SPECIFIC MACHINE: {selected_machine}")
                base_query += " AND machine_no = %s"
                params.append(selected_machine)
            else:
                print(f"🔥 ALL MACHINES for {selected_plant}")

            # Shift filter
            if selected_shift and selected_shift.strip():
                base_query += " AND shift = %s"
                params.append(selected_shift)

            # Time filter
            if start_hour and start_hour.strip():
                base_query += " AND EXTRACT(HOUR FROM timestamp) >= %s"
                params.append(int(start_hour))

            if end_hour and end_hour.strip():
                base_query += " AND EXTRACT(HOUR FROM timestamp) <= %s"
                params.append(int(end_hour))

            base_query += " GROUP BY machine_no ORDER BY production_count DESC"

            # Limit only for all machines view
            if not (selected_machine and selected_machine.strip()):
                base_query += " LIMIT 50"

            print(f"🔧 FINAL QUERY: {base_query}")

            cursor.execute(base_query, params)
            results = cursor.fetchall()

            print(f"✅ Query results: {len(results)} machines")

            if not results:
                return Response(
                    {
                        "success": False,
                        "message": f"No data found for the selected filters. Please check if data exists for {selected_date}.",
                        "suggestion": "Try different date or plant selection.",
                        "machine_data": [],
                    }
                )

            # Build enhanced response
            machine_data = []
            for (
                machine_no,
                entries,
                production,
                first_entry,
                last_entry,
                shifts,
            ) in results:
                # Format times
                first_time = first_entry.strftime("%H:%M:%S") if first_entry else "N/A"
                last_time = last_entry.strftime("%H:%M:%S") if last_entry else "N/A"

                machine_data.append(
                    {
                        "machine_no": str(machine_no),
                        "machine_name": f"Machine {str(machine_no).zfill(2)}",
                        "production_count": int(production) if production else 0,
                        "total_entries": entries,
                        "working_hours": f"{first_time} - {last_time}",
                        "shifts_worked": shifts or "N/A",
                        "status": "Active" if production and production > 0 else "Idle",
                    }
                )

            total_production = sum(m["production_count"] for m in machine_data)
            active_machines = len([m for m in machine_data if m["status"] == "Active"])

            # Smart filter description
            filter_description = f"{selected_plant.upper()} on {selected_date}"
            if selected_machine:
                filter_description += f" | Machine {selected_machine}"
            if start_hour and end_hour:
                filter_description += f" | {start_hour}:00-{end_hour}:00"
            if selected_shift:
                filter_description += f" | Shift {selected_shift}"

            return Response(
                {
                    "success": True,
                    "machine_data": machine_data,
                    "summary": {
                        "total_production": total_production,
                        "total_machines": len(machine_data),
                        "active_machines": active_machines,
                        "idle_machines": len(machine_data) - active_machines,
                        "calculation_method": calculation_note,
                        "filter_description": filter_description,
                    },
                    "filters_applied": {
                        "date": selected_date,
                        "plant": selected_plant,
                        "machine": selected_machine or "All",
                        "shift": selected_shift or "All",
                        "time_range": f"{start_hour or '00'}-{end_hour or '23'}",
                    },
                }
            )

    except Exception as e:
        print(f"❌ Enhanced Machine Production API error: {e}")
        return Response(
            {
                "success": False,
                "error": "Sorry, technical problem occurred. We can solve this as soon as possible.",
                "technical_details": (
                    str(e) if request.GET.get("debug") == "true" else None
                ),
            },
            status=500,
        )


@never_cache
@api_view(["GET"])
def production_line_status_data(request):
    """Enhanced Production Line Status with Smart Filtering"""
    try:
        # Get filters
        selected_date = request.GET.get("date", datetime.now().strftime("%Y-%m-%d"))
        selected_plant = request.GET.get("plant", "plant1_data")
        selected_shift = request.GET.get("shift", "")

        print(f"📋 Enhanced Production Line Status:")
        print(f"   Date: {selected_date}")
        print(f"   Plant: {selected_plant}")
        print(f"   Shift: {selected_shift}")

        # Machine count based on plant — FIXED
        if selected_plant == "plant1_data":
            total_machines = 57
            plant_name = "Manufacturing Plant 1"
        elif selected_plant == "plant2_data":
            total_machines = 49  # FIXED: 26 → 49
            plant_name = "Manufacturing Plant 2"
        else:
            total_machines = 57
            plant_name = "Default Plant"

        production_lines = []

        with connection.cursor() as cursor:
            # FIXED: cumulative_count hataya, sirf SUM(count) use kiya
            # FIXED: real idle_time SUM add kiya efficiency ke liye
            machine_query = f"""
                SELECT 
                    machine_no,
                    COUNT(*) as total_entries,
                    SUM(CASE WHEN count IS NOT NULL THEN count ELSE 0 END) as total_production,
                    SUM(CASE WHEN idle_time IS NOT NULL THEN idle_time ELSE 0 END) as total_idle_minutes,
                    MAX(timestamp) as last_update,
                    STRING_AGG(DISTINCT shift, ', ') as shifts
                FROM {selected_plant}
                WHERE DATE(timestamp) = %s
            """

            params = [selected_date]

            if selected_shift:
                machine_query += " AND shift = %s"
                params.append(selected_shift)

            machine_query += " GROUP BY machine_no ORDER BY machine_no"

            cursor.execute(machine_query, params)
            results = cursor.fetchall()

            # Create machine data dictionary
            machine_dict = {}
            for (
                machine_no,
                entries,
                total_production,
                total_idle_minutes,
                last_update,
                shifts,
            ) in results:

                # FIXED: real efficiency from actual idle_time
                idle_mins = total_idle_minutes or 0
                efficiency = round(((480 - idle_mins) / 480) * 100, 1)
                efficiency = max(0, min(100, efficiency))  # 0-100 ke beech rakho

                machine_dict[str(machine_no)] = {
                    "entries": entries,
                    "production": total_production or 0,
                    "total_idle_minutes": idle_mins,
                    "efficiency": efficiency,
                    "last_update": last_update,
                    "shifts": shifts,
                }

            # Build response for all machines in plant
            for machine_no in range(1, total_machines + 1):
                machine_key = str(machine_no)

                if machine_key in machine_dict:
                    data = machine_dict[machine_key]
                    production = data["production"]
                    efficiency = data["efficiency"]
                    last_update = data["last_update"]
                    shifts = data["shifts"]
                    entries = data["entries"]
                    idle_mins = data["total_idle_minutes"]

                    # Status determine karo real efficiency se
                    if production > 0:
                        if efficiency > 80:
                            status = "Running"
                            status_color = "success"
                        elif efficiency > 50:
                            status = "Slow Operation"
                            status_color = "warning"
                        else:
                            status = "Low Performance"
                            status_color = "warning"
                    else:
                        status = "Idle"
                        status_color = "danger"
                        efficiency = 0

                    # Time difference
                    if last_update:
                        time_diff = datetime.now() - last_update.replace(tzinfo=None)
                        minutes_ago = int(time_diff.total_seconds() / 60)

                        if minutes_ago < 5:
                            last_update_str = "Live"
                        elif minutes_ago < 60:
                            last_update_str = f"{minutes_ago} mins ago"
                        else:
                            hours_ago = int(minutes_ago / 60)
                            last_update_str = f"{hours_ago}h {minutes_ago % 60}m ago"
                    else:
                        last_update_str = "No data"

                else:
                    # No data for this machine
                    production = 0
                    efficiency = 0
                    idle_mins = 0
                    status = "Offline"
                    status_color = "secondary"
                    last_update_str = "No data"
                    shifts = "N/A"
                    entries = 0

                production_lines.append(
                    {
                        "machine_no": machine_no,
                        "machine_name": f"Production Unit Machine {str(machine_no).zfill(2)}",
                        "status": status,
                        "status_color": status_color,
                        "efficiency": round(efficiency, 1),
                        "production_count": int(production),
                        "idle_minutes": int(idle_mins),
                        "total_entries": entries,
                        "last_update": last_update_str,
                        "shifts_worked": shifts,
                        "plant_section": f"{plant_name}",
                    }
                )

        # Summary calculate karo
        total_production = sum(m["production_count"] for m in production_lines)
        running_machines = len(
            [m for m in production_lines if m["status"] == "Running"]
        )
        slow_machines = len(
            [m for m in production_lines if m["status"] == "Slow Operation"]
        )
        idle_machines = len([m for m in production_lines if m["status"] == "Idle"])
        offline_machines = len(
            [m for m in production_lines if m["status"] == "Offline"]
        )
        low_machines = len(
            [m for m in production_lines if m["status"] == "Low Performance"]
        )

        overall_efficiency = (
            sum(m["efficiency"] for m in production_lines) / total_machines
            if total_machines > 0
            else 0
        )
        active_machines = running_machines + slow_machines

        return Response(
            {
                "success": True,
                "production_lines": production_lines,
                "plant_summary": {
                    "plant_name": plant_name,
                    "total_machines": total_machines,
                    "total_production": total_production,
                    "overall_efficiency": round(overall_efficiency, 1),
                    "date": selected_date,
                    "shift": selected_shift or "All Shifts",
                },
                "machine_status_breakdown": {
                    "running": running_machines,
                    "slow_operation": slow_machines,
                    "low_performance": low_machines,
                    "idle": idle_machines,
                    "offline": offline_machines,
                    "active_total": active_machines,
                    "productivity_rate": (
                        round((active_machines / total_machines) * 100, 1)
                        if total_machines > 0
                        else 0
                    ),
                },
                "filters_applied": {
                    "date": selected_date,
                    "plant": selected_plant,
                    "shift": selected_shift or "All",
                },
                "last_updated": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    except Exception as e:
        print(f"❌ Production Line Status API error: {e}")
        return Response(
            {
                "success": False,
                "error": "Sorry, technical problem occurred.",
                "suggestion": "Please try again or contact technical support.",
                "technical_details": (
                    str(e) if request.GET.get("debug") == "true" else None
                ),
            },
            status=500,
        )


from datetime import datetime, timedelta, time as dt_time
from django.utils import timezone


def get_current_operator_shift():
    """
    Shift A : 08:30 AM -> 08:00 PM
    Break   : 08:00 PM -> 08:30 PM
    Shift B : 08:30 PM -> 08:00 AM
    Break   : 08:00 AM -> 08:30 AM
    """

    now_local = timezone.localtime(timezone.now())
    today = now_local.date()
    current_time = now_local.time()
    tz = timezone.get_current_timezone()

    # SHIFT A
    if dt_time(8, 30) <= current_time < dt_time(20, 0):
        shift = "A"

        start = timezone.make_aware(datetime.combine(today, dt_time(8, 30)), tz)

        end = timezone.make_aware(datetime.combine(today, dt_time(20, 0)), tz)

        return shift, start, end

    # SHIFT B - Evening
    if current_time >= dt_time(20, 30):
        shift = "B"

        start = timezone.make_aware(datetime.combine(today, dt_time(20, 30)), tz)

        end = timezone.make_aware(
            datetime.combine(today + timedelta(days=1), dt_time(8, 0)), tz
        )

        return shift, start, end

    # SHIFT B - After midnight
    if current_time < dt_time(8, 0):
        shift = "B"

        start = timezone.make_aware(
            datetime.combine(today - timedelta(days=1), dt_time(20, 30)), tz
        )

        end = timezone.make_aware(datetime.combine(today, dt_time(8, 0)), tz)

        return shift, start, end

    # 08:00-08:30 AM or 08:00-08:30 PM = shift gap
    return None, None, None


def get_assignment_shift_end(assignment):
    """
    Assignment jis shift me create hua tha,
    us shift ka exact end return karega.
    """

    start_local = timezone.localtime(assignment.start_time)
    date = start_local.date()
    tz = timezone.get_current_timezone()

    if assignment.shift == "A":
        end_naive = datetime.combine(date, dt_time(20, 0))

    elif assignment.shift == "B":

        # Evening me start hua B shift
        if start_local.time() >= dt_time(20, 30):
            end_naive = datetime.combine(date + timedelta(days=1), dt_time(8, 0))

        # Midnight ke baad assignment hua
        else:
            end_naive = datetime.combine(date, dt_time(8, 0))

    else:
        return None

    return timezone.make_aware(end_naive, tz)


PLANT_DATA_TABLES = {
    "plant_1": '"live_data"."plant1_data"',
    "plant_2": '"live_data"."plant2_data"',
}


def get_operator_last_count_time(
    plant,
    machine_no,
    start_time,
    end_time,
):
    """
    Operator assignment start hone ke baad aur shift/operator
    end hone se pehle ka LAST valid production count time.
    """

    table = PLANT_DATA_TABLES.get(plant)

    if not table:
        return None

    start_local = timezone.localtime(start_time)
    end_local = timezone.localtime(end_time)

    # plant1_data / plant2_data timestamps local DB time hain
    start_naive = start_local.replace(
        tzinfo=None,
        microsecond=0,
    )

    end_naive = end_local.replace(
        tzinfo=None,
        microsecond=0,
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT MAX(timestamp)
                FROM {table}
                WHERE TRIM(machine_no::text) = %s
                  AND timestamp >= %s
                  AND timestamp <= %s
                  AND COALESCE(count, 0) > 0
                """,
                [
                    str(machine_no),
                    start_naive,
                    end_naive,
                ],
            )

            row = cursor.fetchone()

        if not row or not row[0]:
            return None

        last_count = row[0]

        if timezone.is_naive(last_count):
            last_count = timezone.make_aware(
                last_count,
                timezone.get_current_timezone(),
            )

        return last_count

    except Exception as e:
        print(f"❌ Last count error | " f"{plant} | M{machine_no} | {e}")
        return None


def close_expired_operator_assignments(plant=None):
    """
    Close ONLY assignments whose own shift has actually finished.

    Important:
    - Temporary machine OFF/ON does NOT close the operator assignment.
    - Operator change is handled separately at the actual change time.
    - Shift completion always saves the exact scheduled shift end time.
    - Last production count time is NOT used as assignment.end_time.
    """

    now = timezone.now()

    active_assignments = OperatorAssignment.objects.filter(is_current=True)

    if plant:
        active_assignments = active_assignments.filter(plant=plant)

    completed_count = 0

    for assignment in active_assignments:

        shift_end = get_assignment_shift_end(assignment)

        if not shift_end:
            continue

        # Shift is still running -> keep assignment active.
        if now < shift_end:
            continue

        # Shift is over.
        # Save EXACT scheduled shift end time, even if this function
        # runs a few minutes later and even if the last count was earlier.
        assignment.status = "Completed"
        assignment.reason = "Shift Over"
        assignment.end_time = shift_end
        assignment.is_current = False

        assignment.save(
            update_fields=[
                "status",
                "reason",
                "end_time",
                "is_current",
            ]
        )

        completed_count += 1

        print(
            f"✅ OPERATOR SHIFT CLOSED | "
            f"{assignment.plant} | "
            f"M{assignment.machine_no} | "
            f"{assignment.operator_name} | "
            f"Start={assignment.start_time} | "
            f"End={shift_end}"
        )

    return completed_count


@api_view(["POST"])
def end_operator_shift(request):
    """
    Close active assignments only when their scheduled shift is actually over.

    This endpoint will NOT close operators early.
    end_time is always the exact scheduled shift end.
    """

    try:
        plant = request.data.get("plant")

        if plant not in [
            "plant_1",
            "plant_2",
        ]:
            return Response(
                {
                    "success": False,
                    "message": "Invalid plant",
                },
                status=400,
            )

        completed_count = close_expired_operator_assignments(plant=plant)

        still_active = OperatorAssignment.objects.filter(
            plant=plant,
            is_current=True,
        ).count()

        return Response(
            {
                "success": True,
                "message": (
                    "Expired shift assignments closed successfully."
                    if completed_count
                    else "No shift-over assignment found yet."
                ),
                "completed_assignments": completed_count,
                "still_active_assignments": still_active,
            }
        )

    except Exception as e:
        print(f"End shift error: {e}")

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


# ========== NEW OPERATOR ASSIGNMENT APIs ==========


def get_user_allowed_plants(user):
    """
    Returns plants this logged-in user is allowed to access.
    """

    if not user or not user.is_authenticated:
        return []

    # Admin can access both plants
    if user.is_superuser:
        return ["plant_1", "plant_2"]

    groups = {
        str(name).strip().lower() for name in user.groups.values_list("name", flat=True)
    }

    allowed = []

    if "plant_1_user" in groups:
        allowed.append("plant_1")

    if "plant_2_user" in groups:
        allowed.append("plant_2")

    return allowed


def resolve_user_plant(request):
    """
    Normal user:
        Plant automatically comes from login group.

    Superuser / user having both plant groups:
        requested plant is allowed.
    """

    allowed_plants = get_user_allowed_plants(request.user)

    if not allowed_plants:
        return None, [], "No plant access assigned to this user."

    if request.method == "GET":
        requested_plant = str(request.GET.get("plant") or "").strip().lower()
    else:
        requested_plant = str(request.data.get("plant") or "").strip().lower()

    # User belongs to only one plant
    if len(allowed_plants) == 1:
        return allowed_plants[0], allowed_plants, None

    # Admin / multi-plant user
    if requested_plant in allowed_plants:
        return requested_plant, allowed_plants, None

    return allowed_plants[0], allowed_plants, None


def operator_seconds_display(total_seconds):
    total_seconds = max(0, int(total_seconds or 0))

    hours = total_seconds // 3600
    minutes = (total_seconds % 3600) // 60
    seconds = total_seconds % 60

    if hours:
        return f"{hours}h {minutes}m"

    if minutes:
        return f"{minutes}m {seconds}s"

    return f"{seconds}s"


def get_operator_period_window(period, anchor_date=None):
    import pytz

    ist = pytz.timezone("Asia/Kolkata")

    if anchor_date:
        selected_date = datetime.strptime(
            anchor_date,
            "%Y-%m-%d",
        ).date()
    else:
        selected_date = timezone.localtime().date()

    period = str(period or "today").lower()

    if period == "today":

        start_date = selected_date
        end_date = selected_date + timedelta(days=1)

    elif period == "weekly":

        # Monday -> next Monday
        start_date = selected_date - timedelta(days=selected_date.weekday())
        end_date = start_date + timedelta(days=7)

    elif period == "monthly":

        start_date = selected_date.replace(day=1)

        if start_date.month == 12:
            end_date = start_date.replace(
                year=start_date.year + 1,
                month=1,
            )
        else:
            end_date = start_date.replace(
                month=start_date.month + 1,
            )

    elif period == "yearly":

        start_date = selected_date.replace(
            month=1,
            day=1,
        )

        end_date = start_date.replace(
            year=start_date.year + 1,
        )

    else:
        raise ValueError("period must be today, weekly, monthly or yearly")

    start = ist.localize(datetime.combine(start_date, dt_time.min))

    end = ist.localize(datetime.combine(end_date, dt_time.min))

    return start, end


def get_operator_production(
    plant,
    machine_no,
    start_at,
    end_at,
):
    import pytz

    ist = pytz.timezone("Asia/Kolkata")

    table_map = {
        "plant_1": "live_data.plant1_data",
        "plant_2": "live_data.plant2_data",
    }

    table_name = table_map[plant]

    # Production timestamp is WITHOUT TIME ZONE.
    # Convert assignment timestamps to local IST naive timestamps.
    start_naive = start_at.astimezone(ist).replace(tzinfo=None)

    end_naive = end_at.astimezone(ist).replace(tzinfo=None)

    with connection.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT COALESCE(SUM(count), 0)
            FROM {table_name}
            WHERE TRIM(machine_no::text) = %s
              AND timestamp >= %s::timestamp WITHOUT TIME ZONE
              AND timestamp <  %s::timestamp WITHOUT TIME ZONE
            """,
            [
                str(machine_no),
                start_naive,
                end_naive,
            ],
        )

        result = cursor.fetchone()

    return int(result[0] or 0)


def merge_operator_intervals(intervals):
    if not intervals:
        return []

    intervals = sorted(
        [(start, end) for start, end in intervals if start and end and end > start],
        key=lambda x: x[0],
    )

    if not intervals:
        return []

    merged = [list(intervals[0])]

    for start, end in intervals[1:]:

        last_start, last_end = merged[-1]

        if start <= last_end:
            if end > last_end:
                merged[-1][1] = end
        else:
            merged.append([start, end])

    return [(start, end) for start, end in merged]


def subtract_operator_intervals(base, blocked):
    base = merge_operator_intervals(base)
    blocked = merge_operator_intervals(blocked)

    result = []

    for base_start, base_end in base:

        pieces = [(base_start, base_end)]

        for block_start, block_end in blocked:

            next_pieces = []

            for piece_start, piece_end in pieces:

                if block_end <= piece_start or block_start >= piece_end:
                    next_pieces.append((piece_start, piece_end))
                    continue

                if piece_start < block_start:
                    next_pieces.append((piece_start, block_start))

                if block_end < piece_end:
                    next_pieces.append((block_end, piece_end))

            pieces = next_pieces

        result.extend(pieces)

    return result


def get_operator_idle_seconds(
    plant,
    machine_no,
    assignment_start,
    assignment_end,
):
    plant_location = "Plant 1" if plant == "plant_1" else "Plant 2"

    try:
        machine_number = int(machine_no)
    except (TypeError, ValueError):
        return 0, 0

    # One-hour lookback lets us rebuild a HOUR_CHANGE chain
    # which started immediately before the operator assignment.
    lookup_start = assignment_start - timedelta(hours=1)

    rows = list(
        IdealTimeSegmentReason.objects.filter(
            plant_location=plant_location,
            machine_no=machine_number,
            ideal_start_at__lt=assignment_end,
        )
        .filter(Q(ideal_end_at__gt=lookup_start) | Q(ideal_end_at__isnull=True))
        .values(
            "id",
            "ideal_mode",
            "ideal_start_at",
            "ideal_end_at",
            "ideal_time",
            "closed_by",
        )
        .order_by(
            "ideal_start_at",
            "id",
        )
    )

    now = timezone.now()

    # Remove exact duplicate physical rows.
    unique = {}

    for row in rows:

        mode = str(row["ideal_mode"] or "").strip().upper()

        if mode not in ["ONLINE", "OFFLINE"]:
            continue

        start = row["ideal_start_at"]

        if not start:
            continue

        if row["ideal_end_at"]:
            end = row["ideal_end_at"]

            if int(row["ideal_time"] or 0) <= 0:
                continue
        else:
            end = min(
                now,
                assignment_end,
            )

        if end <= start:
            continue

        key = (
            mode,
            start,
            end,
        )

        old = unique.get(key)

        if old is None or int(row["id"]) > int(old["id"]):
            row["_effective_end"] = end
            row["_mode"] = mode
            unique[key] = row

    clean_rows = sorted(
        unique.values(),
        key=lambda r: (
            r["_mode"],
            r["ideal_start_at"],
            r["id"],
        ),
    )

    final_intervals = {
        "ONLINE": [],
        "OFFLINE": [],
    }

    # Build logical event chains.
    for mode in ["ONLINE", "OFFLINE"]:

        mode_rows = [row for row in clean_rows if row["_mode"] == mode]

        current_group = []

        def finish_group(group):

            if not group:
                return

            logical_start = group[0]["ideal_start_at"]
            logical_end = group[-1]["_effective_end"]

            if logical_end <= logical_start:
                return

            logical_seconds = int((logical_end - logical_start).total_seconds())

            # Same threshold used by your current
            # machine-history logic.
            # ONLINE idle only after 3 minutes
            if mode == "ONLINE" and logical_seconds < 180:
                return

            # OFFLINE time counts immediately
            if mode == "OFFLINE" and logical_seconds <= 0:
                return

            overlap_start = max(
                logical_start,
                assignment_start,
            )

            overlap_end = min(
                logical_end,
                assignment_end,
            )

            if overlap_end > overlap_start:
                final_intervals[mode].append(
                    (
                        overlap_start,
                        overlap_end,
                    )
                )

        for row in mode_rows:

            if not current_group:
                current_group = [row]
                continue

            previous = current_group[-1]

            previous_end = previous["_effective_end"]
            current_start = row["ideal_start_at"]

            gap = abs((current_start - previous_end).total_seconds())

            same_logical_event = (
                str(previous["closed_by"] or "").strip().upper() == "HOUR_CHANGE"
                and gap <= 2
            )

            if same_logical_event:
                current_group.append(row)
            else:
                finish_group(current_group)
                current_group = [row]

        finish_group(current_group)

    offline_ranges = merge_operator_intervals(final_intervals["OFFLINE"])

    online_ranges = merge_operator_intervals(final_intervals["ONLINE"])

    # Machine cannot be ONLINE-idle and OFFLINE
    # during the same physical seconds.
    online_ranges = subtract_operator_intervals(
        online_ranges,
        offline_ranges,
    )

    online_seconds = sum(
        int((end - start).total_seconds()) for start, end in online_ranges
    )

    offline_seconds = sum(
        int((end - start).total_seconds()) for start, end in offline_ranges
    )

    return online_seconds, offline_seconds


@never_cache
@api_view(["GET"])
@permission_classes([IsAuthenticated])
def get_operator_profile_history(request):
    try:

        close_expired_operator_assignments()
        operator_id = request.GET.get("operator_id")

        if not operator_id:
            return Response(
                {
                    "success": False,
                    "message": "operator_id is required",
                },
                status=400,
            )

        period = str(
            request.GET.get(
                "period",
                "today",
            )
        ).lower()

        selected_date = request.GET.get("date")

        plant, allowed_plants, error = resolve_user_plant(request)

        if error:
            return Response(
                {
                    "success": False,
                    "message": error,
                },
                status=403,
            )

        try:
            period_start, period_end = get_operator_period_window(
                period,
                selected_date,
            )
        except ValueError as e:
            return Response(
                {
                    "success": False,
                    "message": str(e),
                },
                status=400,
            )

        operator = Operator.objects.filter(
            id=operator_id,
            plant=plant,
            is_active=True,
        ).first()

        if not operator:
            return Response(
                {
                    "success": False,
                    "message": ("Operator not found in your plant."),
                },
                status=404,
            )

        # Assignment overlaps selected period.
        assignments = (
            OperatorAssignment.objects.filter(
                plant=plant,
                operator_id=operator.id,
                start_time__lt=period_end,
            )
            .filter(Q(end_time__gt=period_start) | Q(end_time__isnull=True))
            .order_by("start_time", "id")
        )

        now = timezone.now()

        assignment_history = []

        total_production = 0
        total_assigned_seconds = 0
        total_online_idle_seconds = 0
        total_offline_idle_seconds = 0

        for assignment in assignments:

            effective_start = max(
                assignment.start_time,
                period_start,
            )

            actual_end = assignment.end_time if assignment.end_time else now

            effective_end = min(
                actual_end,
                period_end,
            )

            if effective_end <= effective_start:
                continue

            duration_seconds = int((effective_end - effective_start).total_seconds())

            production = get_operator_production(
                plant=plant,
                machine_no=assignment.machine_no,
                start_at=effective_start,
                end_at=effective_end,
            )

            (
                online_idle_seconds,
                offline_idle_seconds,
            ) = get_operator_idle_seconds(
                plant=plant,
                machine_no=assignment.machine_no,
                assignment_start=effective_start,
                assignment_end=effective_end,
            )

            total_production += production

            total_assigned_seconds += duration_seconds

            total_online_idle_seconds += online_idle_seconds

            total_offline_idle_seconds += offline_idle_seconds

            assignment_history.append(
                {
                    "id": assignment.id,
                    "machine_no": assignment.machine_no,
                    "shift": assignment.shift,
                    "status": assignment.status,
                    "reason": assignment.reason,
                    "remarks": assignment.remarks,
                    "is_current": assignment.is_current,
                    "start_time": (timezone.localtime(effective_start).isoformat()),
                    "end_time": (timezone.localtime(effective_end).isoformat()),
                    "duration_seconds": (duration_seconds),
                    "duration_display": (operator_seconds_display(duration_seconds)),
                    "production": production,
                    "online_idle_seconds": (online_idle_seconds),
                    "online_idle_display": (
                        operator_seconds_display(online_idle_seconds)
                    ),
                    "offline_idle_seconds": (offline_idle_seconds),
                    "offline_idle_display": (
                        operator_seconds_display(offline_idle_seconds)
                    ),
                }
            )

        current_assignment = (
            OperatorAssignment.objects.filter(
                plant=plant,
                operator_id=operator.id,
                is_current=True,
            )
            .order_by("-start_time", "-id")
            .first()
        )

        previous_assignment = (
            OperatorAssignment.objects.filter(
                plant=plant,
                operator_id=operator.id,
                is_current=False,
            )
            .order_by(
                "-end_time",
                "-start_time",
                "-id",
            )
            .first()
        )

        if current_assignment:

            current_status = {
                "status": "Assigned",
                "machine_no": (current_assignment.machine_no),
                "shift": current_assignment.shift,
                "since": (
                    timezone.localtime(current_assignment.start_time).isoformat()
                ),
            }

        else:

            current_status = {
                "status": "Free",
                "machine_no": None,
                "shift": None,
                "since": (
                    timezone.localtime(previous_assignment.end_time).isoformat()
                    if (previous_assignment and previous_assignment.end_time)
                    else None
                ),
            }

        productive_seconds = max(
            0,
            total_assigned_seconds
            - total_online_idle_seconds
            - total_offline_idle_seconds,
        )

        return Response(
            {
                "success": True,
                "plant": plant,
                "allowed_plants": allowed_plants,
                "period": period,
                "period_start": (timezone.localtime(period_start).isoformat()),
                "period_end": (timezone.localtime(period_end).isoformat()),
                "operator": {
                    "id": operator.id,
                    "name": operator.name,
                    "employee_code": (
                        getattr(
                            operator,
                            "employee_code",
                            "",
                        )
                        or ""
                    ),
                    # These return null/blank if those
                    # fields don't exist in your Operator model.
                    "department": getattr(
                        operator,
                        "department",
                        None,
                    ),
                    "phone": getattr(
                        operator,
                        "phone",
                        None,
                    ),
                    "email": getattr(
                        operator,
                        "email",
                        None,
                    ),
                },
                "current_status": current_status,
                "insights": {
                    "total_production": (total_production),
                    "working_seconds": (total_assigned_seconds),
                    "working_display": (
                        operator_seconds_display(total_assigned_seconds)
                    ),
                    "productive_seconds": (productive_seconds),
                    "productive_display": (
                        operator_seconds_display(productive_seconds)
                    ),
                    "online_idle_seconds": (total_online_idle_seconds),
                    "online_idle_display": (
                        operator_seconds_display(total_online_idle_seconds)
                    ),
                    "offline_idle_seconds": (total_offline_idle_seconds),
                    "offline_idle_display": (
                        operator_seconds_display(total_offline_idle_seconds)
                    ),
                    "assignment_count": len(assignment_history),
                    "previous_machine": (
                        previous_assignment.machine_no if previous_assignment else None
                    ),
                },
                "assignment_history": (assignment_history),
                # Same data is suitable for the
                # Work Breakdown cards.
                "work_breakdown": (assignment_history),
            }
        )

    except Exception as e:
        traceback.print_exc()

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


@api_view(["GET"])
def get_previous_operator_assignment(request):
    """
    Return last completed/transferred operator
    for selected machine.
    """

    try:
        close_expired_operator_assignments()

        plant = request.GET.get("plant")
        machine_no = request.GET.get("machine_no")

        if not plant or not machine_no:
            return Response(
                {
                    "success": False,
                    "message": "plant and machine_no are required",
                },
                status=400,
            )

        previous = (
            OperatorAssignment.objects.filter(
                plant=plant,
                machine_no=str(machine_no),
                is_current=False,
            )
            .order_by(
                "-end_time",
                "-start_time",
                "-id",
            )
            .first()
        )

        if not previous:
            return Response(
                {
                    "success": True,
                    "assignment": None,
                }
            )

        return Response(
            {
                "success": True,
                "assignment": {
                    "id": previous.id,
                    "plant": previous.plant,
                    "machine_no": previous.machine_no,
                    "operator_name": previous.operator_name,
                    "shift": previous.shift,
                    "status": previous.status,
                    "reason": previous.reason,
                    "start_time": (
                        timezone.localtime(previous.start_time).isoformat()
                        if previous.start_time
                        else None
                    ),
                    "end_time": (
                        timezone.localtime(previous.end_time).isoformat()
                        if previous.end_time
                        else None
                    ),
                },
            }
        )

    except Exception as e:
        print(f"Previous assignment error: {e}")

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


from django.db.models.functions import Lower


from django.db.models import Q
from django.db.models.functions import Lower
from rest_framework.decorators import api_view
from rest_framework.response import Response
from rest_framework import status

from .models import Operator


@api_view(["GET"])
def get_operators_by_plant(request):
    try:
        plant = str(request.GET.get("plant") or "").strip().lower()

        if plant not in ["plant_1", "plant_2"]:
            return Response(
                {
                    "success": False,
                    "message": "Valid plant is required. Use plant_1 or plant_2.",
                    "operators": [],
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        search = str(request.GET.get("q") or "").strip()

        operators = Operator.objects.filter(
            plant=plant,
            is_active=True,
        )

        if search:
            operators = operators.filter(
                Q(name__icontains=search) | Q(employee_code__icontains=search)
            )

        operators = operators.order_by(Lower("name")).values(
            "id",
            "name",
            "employee_code",
            "plant",
        )

        operator_list = list(operators)

        return Response(
            {
                "success": True,
                "plant": plant,
                "operators": operator_list,
                "count": len(operator_list),
            },
            status=status.HTTP_200_OK,
        )

    except Exception as e:
        print(f"❌ Error fetching operators: {e}", flush=True)

        return Response(
            {
                "success": False,
                "error": str(e),
                "operators": [],
            },
            status=status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


@api_view(["POST"])
def add_operator(request):
    try:
        name = str(request.data.get("name") or "").strip()

        plant = str(request.data.get("plant") or "").strip().lower()

        employee_code = request.data.get("employee_code")

        # IMPORTANT:
        # "", spaces and 0 should not be stored.
        if employee_code is not None:
            employee_code = str(employee_code).strip()

        if not employee_code or employee_code == "0":
            employee_code = None

        if not name:
            return Response(
                {
                    "success": False,
                    "message": "Operator name is required.",
                },
                status=400,
            )

        if plant not in [
            "plant_1",
            "plant_2",
        ]:
            return Response(
                {
                    "success": False,
                    "message": "Invalid plant.",
                },
                status=400,
            )

        existing = Operator.objects.filter(
            name__iexact=name,
            plant=plant,
        ).first()

        if existing:
            return Response(
                {
                    "success": False,
                    "message": (
                        f"{name} already exists in "
                        f"{plant.replace('_', ' ').title()}."
                    ),
                },
                status=400,
            )

        operator = Operator.objects.create(
            name=name,
            plant=plant,
            employee_code=employee_code,
            is_active=True,
        )

        return Response(
            {
                "success": True,
                "message": (f"{name} added successfully."),
                "operator": {
                    "id": operator.id,
                    "name": operator.name,
                    "employee_code": (operator.employee_code),
                    "plant": operator.plant,
                },
            },
            status=201,
        )

    except Exception as e:
        print(f"❌ Error adding operator: {e}", flush=True)

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


@api_view(["GET"])
def get_machines_by_plant(request):
    """Get machine numbers based on plant"""
    try:
        plant = request.GET.get("plant", "plant_2")

        if plant == "plant_1":
            machines = list(range(1, 58))  # 1 to 56
            plant_name = "Plant 1"
        elif plant == "plant_2":
            machines = list(range(1, 21)) + list(range(41, 47))  # 1-20, 41-46
            plant_name = "Plant 2"
        else:
            return Response(
                {"success": False, "message": "Invalid plant. Use plant_1 or plant_2"},
                status=400,
            )

        return Response(
            {
                "success": True,
                "plant": plant,
                "plant_name": plant_name,
                "machines": machines,
                "count": len(machines),
            }
        )

    except Exception as e:
        print(f"❌ Error fetching machines: {e}")
        return Response({"success": False, "error": str(e)}, status=500)


from rest_framework.response import Response
from rest_framework.decorators import api_view
from django.utils import timezone
from .models import Operator, OperatorAssignment  # Ensure ye models imported hain


@api_view(["POST"])
@permission_classes([IsAuthenticated])
def save_operator_assignment(request):
    """Save operator assignment to an ONLINE machine."""

    try:
        # First close only assignments whose previous shift has actually ended.
        close_expired_operator_assignments()

        # Plant is resolved from logged-in user.
        plant, allowed_plants, error = resolve_user_plant(request)

        if error:
            return Response(
                {
                    "success": False,
                    "message": error,
                },
                status=403,
            )

        operator_name = request.data.get("operator_name")
        machine_no = request.data.get("machine_no")
        assigned_by = request.user.username
        override = request.data.get("override", False)

        # Resolve current shift only once.
        shift, shift_start, shift_end = get_current_operator_shift()

        # 08:00-08:30 gap: no active shift, so no new assignment.
        if not shift:
            return Response(
                {
                    "success": False,
                    "message": (
                        "No active shift right now. "
                        "Operator assignment is not allowed."
                    ),
                },
                status=400,
            )

        if not operator_name or not machine_no:
            return Response(
                {
                    "success": False,
                    "message": "Operator and machine are required",
                },
                status=400,
            )

        # Operator ID.
        if operator_name == "No Operator Available":
            operator_id = 0
        else:
            operator = Operator.objects.filter(
                name=operator_name,
                plant=plant,
                is_active=True,
            ).first()

            if not operator:
                return Response(
                    {
                        "success": False,
                        "message": "Operator not found",
                    },
                    status=404,
                )

            operator_id = operator.id

        # Machine must be ONLINE for a NEW assignment.
        # Existing assignments are NOT removed when a machine temporarily
        # goes OFFLINE (lunch/tea/material wait/etc.).
        if not is_machine_online_for_assignment(
            plant,
            machine_no,
        ):
            return Response(
                {
                    "success": False,
                    "message": (
                        f"Machine {machine_no} is OFFLINE. "
                        "Operator cannot be assigned."
                    ),
                },
                status=409,
            )

        # Current assignment on this machine.
        existing_machine = OperatorAssignment.objects.filter(
            plant=plant,
            machine_no=str(machine_no),
            is_current=True,
        ).first()

        # Current assignment of this operator on another machine.
        existing_operator = OperatorAssignment.objects.filter(
            plant=plant,
            operator_id=operator_id,
            is_current=True,
        ).first()

        # Same operator is already on the same machine:
        # do not create a duplicate row.
        if existing_machine and existing_machine.operator_id == operator_id:
            return Response(
                {
                    "success": True,
                    "message": (
                        f"{operator_name} is already assigned "
                        f"to Machine {machine_no}"
                    ),
                    "assignment": {
                        "id": existing_machine.id,
                    },
                },
                status=200,
            )

        # Normal assignment: machine and operator both must be free.
        if not override:
            if existing_machine:
                return Response(
                    {
                        "success": False,
                        "message": f"Machine {machine_no} is busy",
                    },
                    status=400,
                )

            if existing_operator and operator_id != 0:
                return Response(
                    {
                        "success": False,
                        "message": (
                            f"{operator_name} is busy on Machine "
                            f"{existing_operator.machine_no}"
                        ),
                    },
                    status=400,
                )

        # Reallocation / operator change.
        # Old assignment closes at the EXACT operator-change time.
        if override:
            change_time = timezone.now()

            if existing_machine:
                existing_machine.status = "Transferred"
                existing_machine.end_time = change_time
                existing_machine.is_current = False
                existing_machine.save(
                    update_fields=[
                        "status",
                        "end_time",
                        "is_current",
                    ]
                )

            if (
                existing_operator
                and operator_id != 0
                and (
                    not existing_machine or existing_operator.id != existing_machine.id
                )
            ):
                existing_operator.status = "Transferred"
                existing_operator.end_time = change_time
                existing_operator.is_current = False
                existing_operator.save(
                    update_fields=[
                        "status",
                        "end_time",
                        "is_current",
                    ]
                )
        else:
            change_time = timezone.now()

        # New/current assignment.
        assignment = OperatorAssignment.objects.create(
            plant=plant,
            operator_id=operator_id,
            operator_name=operator_name,
            machine_no=str(machine_no),
            shift=shift,
            start_time=change_time,
            status="Assigned",
            reason="Operator Reallocated" if override else "Initial Assignment",
            remarks="",
            assigned_by=assigned_by,
            is_current=True,
        )

        return Response(
            {
                "success": True,
                "message": f"{operator_name} assigned successfully",
                "assignment": {
                    "id": assignment.id,
                },
            }
        )

    except Exception as e:
        import traceback

        print(f"❌ Error saving assignment: {e}")
        traceback.print_exc()

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


def is_machine_online_for_assignment(plant, machine_no):

    machine_no = int(machine_no)

    if plant == "plant_1":
        from apps.mqtt.simple_plant1 import PLANT1_EXACT_REQUIREMENT_STATE as state

    elif plant == "plant_2":
        from apps.mqtt.simple_plant2 import PLANT2_EXACT_REQUIREMENT_STATE as state

    else:
        return False

    status_info = state.get_machine_status(machine_no)

    return bool(status_info.get("machine_on"))


@api_view(["GET"])
def get_operator_assignments(request):
    """Current machine assignments"""

    try:
        # FIRST automatically complete previous shift
        close_expired_operator_assignments()

        plant = request.GET.get("plant")

        queryset = OperatorAssignment.objects.filter(is_current=True)

        if plant:
            queryset = queryset.filter(plant=plant)

        queryset = queryset.order_by("machine_no")

        data = []

        for a in queryset:

            data.append(
                {
                    "id": a.id,
                    "plant": a.plant,
                    "machine_no": a.machine_no,
                    "operator_name": a.operator_name,
                    "shift": a.shift,
                    "status": a.status,
                    "start_time": timezone.localtime(a.start_time).strftime(
                        "%Y-%m-%d %I:%M %p"
                    ),
                }
            )

        return Response(
            {
                "success": True,
                "assignments": data,
            }
        )

    except Exception as e:
        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


@api_view(["POST"])
@permission_classes([IsAuthenticated])
def transfer_operator(request):
    """Transfer operator from one machine to another"""

    try:
        close_expired_operator_assignments()

        plant, allowed_plants, error = resolve_user_plant(request)

        if error:
            return Response(
                {
                    "success": False,
                    "message": error,
                },
                status=403,
            )

        operator_name = request.data.get("operator_name")

        from_machine = str(request.data.get("from_machine") or "").strip()

        to_machine = str(request.data.get("to_machine") or "").strip()

        shift = request.data.get("shift")

        reason = request.data.get(
            "reason",
            "",
        )

        remarks = request.data.get(
            "remarks",
            "",
        )

        assigned_by = request.user.username

        if not all(
            [
                operator_name,
                from_machine,
                to_machine,
                shift,
            ]
        ):
            return Response(
                {
                    "success": False,
                    "message": "All required fields are missing",
                },
                status=400,
            )

        # your existing code continues from:
        # current = OperatorAssignment.objects.filter(...)

        # Check current assignment
        current = OperatorAssignment.objects.filter(
            plant=plant,
            machine_no=from_machine,
            operator_name=operator_name,
            is_current=True,
        ).first()

        if not current:
            return Response(
                {
                    "success": False,
                    "message": "Current assignment not found",
                },
                status=404,
            )

        # Check destination machine
        machine_busy = OperatorAssignment.objects.filter(
            plant=plant,
            machine_no=to_machine,
            is_current=True,
        ).first()

        if machine_busy:
            return Response(
                {
                    "success": False,
                    "message": f"Machine {to_machine} already assigned to {machine_busy.operator_name}",
                },
                status=400,
            )

        # Close old assignment
        current.status = "Transferred"
        current.end_time = timezone.now()
        current.reason = reason
        current.remarks = remarks
        current.assigned_by = assigned_by
        current.is_current = False
        current.save()

        # Create new assignment
        new_assignment = OperatorAssignment.objects.create(
            plant=plant,
            machine_no=to_machine,
            operator_name=operator_name,
            operator_id=current.operator_id,
            shift=shift,
            start_time=timezone.now(),
            status="Assigned",
            reason=reason,
            remarks=remarks,
            assigned_by=assigned_by,
            is_current=True,
        )

        return Response(
            {
                "success": True,
                "message": f"{operator_name} transferred successfully",
                "assignment": {
                    "id": new_assignment.id,
                    "machine_no": new_assignment.machine_no,
                    "operator_name": new_assignment.operator_name,
                    "status": new_assignment.status,
                },
            }
        )

    except Exception as e:
        print(e)
        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


from django.utils import timezone
from django.db.models import Q
from datetime import datetime


@api_view(["GET"])
def get_assignment_history(request):
    """Complete operator transfer history with Duration Calculation"""
    try:
        plant = request.GET.get("plant")
        date_filter = request.GET.get("date")  # Format: YYYY-MM-DD

        query = OperatorAssignment.objects.all()

        if plant:
            query = query.filter(plant=plant)

        if date_filter:
            # 🔥 FIX: Jo assignment is date ko START hui ya is date ko END hui, dono dikhegi
            query = query.filter(
                Q(start_time__date=date_filter) | Q(end_time__date=date_filter)
            )

        history = query.order_by("-start_time")

        data = []
        for h in history:
            # Time ko India timezone (IST) mein convert kar rahe hain
            start_local = timezone.localtime(h.start_time) if h.start_time else None
            end_local = timezone.localtime(h.end_time) if h.end_time else None

            # 🔥 NAYA: Kitne ghante kaam kiya (Working Hours Calculation)
            working_hours = "0h 0m"
            if start_local:
                # Agar operator abhi bhi kaam kar raha hai, toh current time se minus karenge
                end_calc = (
                    end_local if end_local else timezone.localtime(timezone.now())
                )
                diff = end_calc - start_local
                total_seconds = int(diff.total_seconds())
                hours = total_seconds // 3600
                minutes = (total_seconds % 3600) // 60
                working_hours = f"{hours}h {minutes}m"

            data.append(
                {
                    "id": h.id,
                    "plant": h.plant,
                    "operator_name": h.operator_name,
                    "machine_no": h.machine_no,
                    "shift": h.shift,
                    "status": h.status,
                    "reason": h.reason,
                    "remarks": h.remarks,
                    "assigned_by": h.assigned_by,
                    "start_time": (
                        start_local.strftime("%Y-%m-%d %I:%M %p")
                        if start_local
                        else None
                    ),
                    "end_time": (
                        end_local.strftime("%Y-%m-%d %I:%M %p") if end_local else None
                    ),
                    "duration": working_hours,  # Bhejo UI ko ki kitni der kaam kiya
                    "is_current": h.is_current,
                }
            )

        return Response(
            {
                "success": True,
                "history": data,
            }
        )

    except Exception as e:
        print(f"❌ History Error: {e}")
        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


@api_view(["GET"])
def plant2_hourly_idle(request):
    """
    Get Plant 2 hourly idle time data
    Query params: date, shift, machine_no, start_hour, end_hour
    """
    try:
        # Get filters
        selected_date = request.GET.get("date", datetime.now().strftime("%Y-%m-%d"))
        selected_shift = request.GET.get("shift", None)
        selected_machine = request.GET.get("machine", None)
        start_hour = request.GET.get("start_hour", None)
        end_hour = request.GET.get("end_hour", None)

        # Build query
        queryset = Plant2HourlyIdletime.objects.filter(timestamp__date=selected_date)

        # Apply filters
        if selected_shift:
            queryset = queryset.filter(shift=selected_shift)

        if selected_machine:
            queryset = queryset.filter(machine_no=selected_machine)

        if start_hour:
            queryset = queryset.filter(timestamp__hour__gte=int(start_hour))

        if end_hour:
            queryset = queryset.filter(timestamp__hour__lte=int(end_hour))

        # Get data
        data = queryset.values(
            "timestamp", "machine_no", "tool_id", "idle_time", "shut_height", "shift"
        ).order_by("-timestamp")

        # Format response
        idle_data = []
        for record in data:
            idle_data.append(
                {
                    "timestamp": record["timestamp"].strftime("%Y-%m-%d %H:%M:%S"),
                    "machine_no": record["machine_no"],
                    "tool_id": record["tool_id"],
                    "idle_time": record["idle_time"],
                    "shut_height": str(record["shut_height"]),
                    "shift": record["shift"],
                    "hour": record["timestamp"].hour,
                }
            )

        return Response(
            {
                "success": True,
                "count": len(idle_data),
                "data": idle_data,
                "filters": {
                    "date": selected_date,
                    "shift": selected_shift or "All",
                    "machine": selected_machine or "All",
                    "hours": f"{start_hour or '00'}-{end_hour or '23'}",
                },
            }
        )

    except Exception as e:
        print(f"❌ API Error: {e}")
        import traceback

        traceback.print_exc()
        return Response({"success": False, "error": str(e), "data": []}, status=500)


@api_view(["GET"])
def plant2_hourly_idle_summary(request):
    """
    Get hourly idle summary for all machines
    Query params: date, shift
    """
    try:
        selected_date = request.GET.get("date", datetime.now().strftime("%Y-%m-%d"))
        selected_shift = request.GET.get("shift", None)

        # Build query
        query = """
            SELECT 
                machine_no,
                SUM(idle_time) as total_idle,
                COUNT(*) as hours_recorded,
                MAX(timestamp) as last_update,
                MAX(shift) as shift
            FROM "Plant2_hourly_idle"
            WHERE DATE(timestamp) = %s
        """
        params = [selected_date]

        if selected_shift:
            query += " AND shift = %s"
            params.append(selected_shift)

        query += """
            GROUP BY machine_no
            ORDER BY machine_no
        """

        with connection.cursor() as cursor:
            cursor.execute(query, params)
            results = cursor.fetchall()

        summary_data = []
        for row in results:
            machine_no, total_idle, hours_recorded, last_update, shift = row
            summary_data.append(
                {
                    "machine_no": machine_no,
                    "total_idle_minutes": total_idle,
                    "hours_recorded": hours_recorded,
                    "last_update": (
                        last_update.strftime("%Y-%m-%d %H:%M:%S")
                        if last_update
                        else "N/A"
                    ),
                    "shift": shift or "A",
                }
            )

        return Response(
            {
                "success": True,
                "count": len(summary_data),
                "data": summary_data,
                "date": selected_date,
                "shift": selected_shift or "All",
            }
        )

    except Exception as e:
        print(f"❌ Summary API Error: {e}")
        import traceback

        traceback.print_exc()
        return Response({"success": False, "error": str(e), "data": []}, status=500)


# class CustomTokenObtainPairSerializer(TokenObtainPairSerializer):
#     def validate(self, attrs):
#         # Pehle default validation run karo (ID/Password check)
#         data = super().validate(attrs)

#         # Ab check karo ki user kisi group mein hai ya nahi
#         if self.user.groups.exists():
#             data["role"] = self.user.groups.first().name
#         else:
#             data["role"] = "Default_User"


#         data["username"] = self.user.username
#         return data
class CustomTokenObtainPairSerializer(TokenObtainPairSerializer):
    def validate(self, attrs):
        data = super().validate(attrs)

        groups = list(self.user.groups.values_list("name", flat=True))

        data["role"] = groups[0] if groups else "Default_User"
        data["groups"] = groups
        data["username"] = self.user.username
        data["is_superuser"] = self.user.is_superuser

        return data


class CustomLoginView(TokenObtainPairView):
    serializer_class = CustomTokenObtainPairSerializer


import calendar
from datetime import datetime, timedelta
from django.db import connection
from django.views.decorators.cache import never_cache
from rest_framework.decorators import api_view
from rest_framework.response import Response


@api_view(["GET"])
def get_operator_timeline(request):
    plant = request.GET.get("plant")  # 'plant_1' or 'plant_2'
    machine_no = request.GET.get("machine_no")
    target_date = request.GET.get("date")
    shift = request.GET.get("shift")

    if not all([plant, machine_no, target_date, shift]):
        return JsonResponse({"success": False, "error": "Missing parameters"})

    # Fetch operators assigned to this specific plant and machine on the selected date
    assignments = OperatorAssignment.objects.filter(
        plant=plant, machine_no=machine_no, start_time__date=target_date
    )

    if shift != "ALL":
        assignments = assignments.filter(shift=shift)

    assignments = assignments.order_by("start_time")

    timeline_data = []

    # Table name decide karna plant ke hisaab se
    table_name = (
        "live_data.plant1_data" if plant == "plant_1" else "live_data.plant2_data"
    )

    for assign in assignments:
        # Frontend API response ke liye original timezone-aware time preserve karna
        orig_start_t = assign.start_time
        orig_end_t = assign.end_time

        # SQL Query me filter lagane ke liye time variables
        start_t = assign.start_time
        # Agar end_time null hai matlab operator abhi bhi kam kar raha hai, to current time lenge
        end_t = assign.end_time if assign.end_time else timezone.now()

        # FIX: Convert to Local Time (IST) and remove timezone info for PostgreSQL matching
        if start_t and timezone.is_aware(start_t):
            start_t_local = timezone.localtime(start_t).replace(tzinfo=None)
        else:
            start_t_local = start_t

        if end_t and timezone.is_aware(end_t):
            end_t_local = timezone.localtime(end_t).replace(tzinfo=None)
        else:
            end_t_local = end_t

        # Us specific time frame ke production counts nikalna
        production_count = 0
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""
                    SELECT COALESCE(SUM(count), 0) 
                    FROM {table_name}
                    WHERE machine_no = %s 
                    AND timestamp >= %s 
                    AND timestamp <= %s
                """,
                    [str(machine_no), start_t_local, end_t_local],
                )
                row = cursor.fetchone()
                production_count = int(row[0]) if row else 0
        except Exception as e:
            print(f"Error fetching production count: {e}")

        timeline_data.append(
            {
                "id": assign.id,
                "plant": assign.plant,
                "operator_name": assign.operator_name,
                "machine_no": assign.machine_no,
                "shift": assign.shift,
                # Sending ISO formatted strings for the frontend to parse easily
                "start_time": orig_start_t.isoformat() if orig_start_t else None,
                "end_time": orig_end_t.isoformat() if orig_end_t else None,
                "is_current": assign.is_current,
                "production_count": production_count,
            }
        )

    return JsonResponse({"success": True, "timeline": timeline_data})


# ==========================================
# HELPER FUNCTIONS
# ==========================================


def format_time_duration(minutes):
    if not minutes or minutes == 0:
        return "0 mins"

    hours = int(minutes // 60)
    remaining_mins = minutes % 60
    m = int(remaining_mins)
    s = int(round((remaining_mins - m) * 60))

    if s == 60:
        s = 0
        m += 1
    if m == 60:
        m = 0
        hours += 1

    if hours > 0:
        return f"{hours}hr {m}min {s} sec"
    else:
        if s > 0:
            return f"{m}min {s} sec"
        return f"{m} mins"


def get_plant_table(plant_code):
    """Returns the database table name and total machine count for the given plant."""
    if plant_code == "plant2":
        return "live_data.plant2_data", 49
    # Default to Plant 1
    return "live_data.plant1_data", 57


def get_plant_location_name(plant_code):
    return "Plant 1" if plant_code == "plant1" else "Plant 2"


def get_time_boundaries(year, month, period, target_date_str=None, shift="fullday"):
    now = datetime.now()

    if target_date_str:
        try:
            base_date = datetime.strptime(target_date_str, "%Y-%m-%d")
            year = base_date.year
            month = base_date.month
        except ValueError:
            base_date = now
    else:
        base_date = now

    if period == "today":
        group_by = "EXTRACT(HOUR FROM timestamp)"
        ideal_group_by = "EXTRACT(HOUR FROM ideal_start_at AT TIME ZONE 'Asia/Kolkata')"

        if shift == "shiftA":
            start_date = base_date.replace(hour=8, minute=30, second=0, microsecond=0)
            end_date = base_date.replace(hour=20, minute=0, second=0, microsecond=0)
        elif shift == "shiftB":
            start_date = base_date.replace(hour=20, minute=30, second=0, microsecond=0)
            end_date = (base_date + timedelta(days=1)).replace(
                hour=8, minute=0, second=0, microsecond=0
            )
        else:
            start_date = base_date.replace(hour=0, minute=0, second=0, microsecond=0)
            end_date = start_date + timedelta(days=1)

    elif period == "weekly":
        end_date = base_date.replace(
            hour=0, minute=0, second=0, microsecond=0
        ) + timedelta(days=1)
        start_date = end_date - timedelta(days=7)
        group_by = "EXTRACT(DAY FROM timestamp)"
        ideal_group_by = "EXTRACT(DAY FROM ideal_start_at AT TIME ZONE 'Asia/Kolkata')"
    elif period == "yearly":
        start_date = datetime(year, 1, 1)
        end_date = datetime(year + 1, 1, 1)
        group_by = "EXTRACT(MONTH FROM timestamp)"
        ideal_group_by = (
            "EXTRACT(MONTH FROM ideal_start_at AT TIME ZONE 'Asia/Kolkata')"
        )
    else:  # default 'monthly'
        start_date = datetime(year, month, 1)
        if month == 12:
            end_date = datetime(year + 1, 1, 1)
        else:
            end_date = datetime(year, month + 1, 1)
        group_by = "EXTRACT(DAY FROM timestamp)"
        ideal_group_by = "EXTRACT(DAY FROM ideal_start_at AT TIME ZONE 'Asia/Kolkata')"

    return start_date, end_date, group_by, ideal_group_by


def generate_expected_keys(period, start_date, end_date, year, month, shift="fullday"):
    expected_keys = []
    if period == "today":
        if shift == "shiftA":
            expected_keys = [8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19]
        elif shift == "shiftB":
            expected_keys = [20, 21, 22, 23, 0, 1, 2, 3, 4, 5, 6, 7]
        else:
            expected_keys = list(range(24))
    elif period == "weekly":
        curr = start_date
        while curr < end_date:
            expected_keys.append(curr.day)
            curr += timedelta(days=1)
    elif period == "yearly":
        expected_keys = list(range(1, 13))
    else:
        days_in_month = calendar.monthrange(year, month)[1]
        expected_keys = list(range(1, days_in_month + 1))
    return expected_keys


# ==========================================
# CORE FIX: Python-Side Time Distribution
# ==========================================
def distribute_segments_per_machine(
    segments, start_date, end_date, period, expected_keys
):
    """
    Distributes raw segment time evenly across hours/days and mathematically limits
    them so 1 hour block CANNOT exceed 60 minutes and 1 day CANNOT exceed 1440 mins.
    """
    machine_dict = {}

    for row in segments:
        m_no = row[0]
        mode = row[1]
        start_dt = row[2]
        duration_sec = row[3]

        if not duration_sec or float(duration_sec) <= 0:
            continue

        # Strip timezone to ensure proper bounding calculation
        start_dt = (
            start_dt.replace(tzinfo=None)
            if getattr(start_dt, "tzinfo", None)
            else start_dt
        )
        end_dt = start_dt + timedelta(seconds=float(duration_sec))

        # Bound segment strictly inside the requested global limits
        curr_start = max(start_dt, start_date)
        curr_end = min(end_dt, end_date)

        if m_no not in machine_dict:
            machine_dict[m_no] = {
                key: {"idle": 0.0, "shutdown": 0.0} for key in expected_keys
            }

        while curr_start < curr_end:
            if period == "today":
                key = curr_start.hour
                next_bound = (curr_start + timedelta(hours=1)).replace(
                    minute=0, second=0, microsecond=0
                )
            elif period in ("monthly", "weekly"):
                key = curr_start.day
                next_bound = (curr_start + timedelta(days=1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
            elif period == "yearly":
                key = curr_start.month
                if key == 12:
                    next_bound = datetime(curr_start.year + 1, 1, 1)
                else:
                    next_bound = datetime(curr_start.year, curr_start.month + 1, 1)
            else:
                break

            chunk_end = min(curr_end, next_bound)
            chunk_duration_mins = (chunk_end - curr_start).total_seconds() / 60.0

            if key in machine_dict[m_no]:
                if mode == "ONLINE":
                    machine_dict[m_no][key]["idle"] += chunk_duration_mins
                elif mode == "OFFLINE":
                    machine_dict[m_no][key]["shutdown"] += chunk_duration_mins

            curr_start = chunk_end

    # Finally, Aggregate and strictly CAP per block
    final_aggregated = {key: {"idle": 0.0, "shutdown": 0.0} for key in expected_keys}

    for m_no, m_data in machine_dict.items():
        for key in m_data:
            # Mathematical Caps
            if period == "today":
                max_mins = 60.0
            elif period in ("monthly", "weekly"):
                max_mins = 1440.0
            elif period == "yearly":
                days_in_month = (
                    calendar.monthrange(start_date.year, key)[1]
                    if hasattr(start_date, "year")
                    else 31
                )
                max_mins = days_in_month * 1440.0
            else:
                max_mins = 1440.0

            total = m_data[key]["idle"] + m_data[key]["shutdown"]
            if total > max_mins:
                # Discard overflow proportionally
                scale = max_mins / total
                m_data[key]["idle"] *= scale
                m_data[key]["shutdown"] *= scale

            final_aggregated[key]["idle"] += m_data[key]["idle"]
            final_aggregated[key]["shutdown"] += m_data[key]["shutdown"]

    return final_aggregated


# ==========================================
# APIs
# ==========================================


@never_cache
@api_view(["GET"])
def plant_wise_total(request):
    try:
        return Response(
            {
                "success": True,
                "plant1": {"status": "Active", "total_machines": 57},
                "plant2": {"status": "Active", "total_machines": 49},
            }
        )
    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def date_range(request):
    plant = request.GET.get("plant", "plant1")
    table_name, _ = get_plant_table(plant)

    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT MIN(timestamp), MAX(timestamp) FROM {table_name}")
            row = cursor.fetchone()

        first_date = row[0].strftime("%Y-%m-%d") if row[0] else "2024-01-01"
        last_date = (
            row[1].strftime("%Y-%m-%d")
            if row[1]
            else datetime.now().strftime("%Y-%m-%d")
        )

        return Response(
            {"success": True, "first_date": first_date, "last_date": last_date}
        )
    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def realtime_dashboard(request):
    plant = request.GET.get("plant", "plant1")
    table_name, total_machines = get_plant_table(plant)

    today_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    tomorrow_start = today_start + timedelta(days=1)
    today_str = datetime.now().strftime("%Y-%m-%d")

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"SELECT COUNT(DISTINCT machine_no), SUM(count) FROM {table_name} WHERE timestamp >= %s AND timestamp < %s",
                [today_start, tomorrow_start],
            )
            row = cursor.fetchone()

        return Response(
            {
                "success": True,
                "summary": {
                    "active_machines": row[0] or 0,
                    "total_machines": total_machines,
                    "total_production": row[1] or 0,
                    "date": today_str,
                },
            }
        )
    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def monthly_summary(request):
    plant = request.GET.get("plant", "plant1")
    month = int(request.GET.get("month", datetime.now().month))
    year = int(request.GET.get("year", datetime.now().year))
    period = request.GET.get("period", "monthly")
    target_date_str = request.GET.get("date")
    shift = request.GET.get("shift", "fullday")

    table_name, _ = get_plant_table(plant)
    plant_location = get_plant_location_name(plant)

    start_date, end_date, group_by, ideal_group_by = get_time_boundaries(
        year, month, period, target_date_str, shift
    )

    if target_date_str:
        try:
            base = datetime.strptime(target_date_str, "%Y-%m-%d")
            year, month = base.year, base.month
        except ValueError:
            pass

    expected_keys = generate_expected_keys(
        period, start_date, end_date, year, month, shift
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT {group_by} as time_key, SUM(count) as total_prod
                FROM {table_name}
                WHERE timestamp >= %s AND timestamp < %s
                GROUP BY {group_by}
                """,
                [start_date, end_date],
            )
            prod_results = cursor.fetchall()

            # FIX: Fetch segments raw to process safely via Python
            cursor.execute(
                """
                SELECT 
                    machine_no,
                    ideal_mode,
                    (ideal_start_at AT TIME ZONE 'Asia/Kolkata') as start_dt,
                    ideal_time
                FROM live_data.ideal_time_segments_reason
                WHERE plant_location = %s 
                  AND (ideal_start_at AT TIME ZONE 'Asia/Kolkata') < %s 
                  AND ((ideal_start_at AT TIME ZONE 'Asia/Kolkata') + (ideal_time * interval '1 second')) > %s
                """,
                [plant_location, end_date, start_date],
            )
            idle_segments = cursor.fetchall()

        db_data = {
            key: {"prod": 0, "idle": 0.0, "shutdown": 0.0} for key in expected_keys
        }

        for row in prod_results:
            key = int(row[0]) if row[0] is not None else -1
            if key in db_data:
                db_data[key]["prod"] += row[1] or 0

        # Send raw segments to the Python distributer for overlap calculation and capping
        distributed_idle = distribute_segments_per_machine(
            idle_segments, start_date, end_date, period, expected_keys
        )

        for key in expected_keys:
            db_data[key]["idle"] = round(distributed_idle[key]["idle"], 2)
            db_data[key]["shutdown"] = round(distributed_idle[key]["shutdown"], 2)

        daily_breakdown = []
        total_prod = 0
        total_idle_and_shutdown_mins = 0
        days_with_data = 0

        for key in expected_keys:
            prod = db_data[key]["prod"]
            idle = db_data[key]["idle"]
            shutdown = db_data[key]["shutdown"]

            has_data = prod > 0 or idle > 0 or shutdown > 0
            if has_data:
                days_with_data += 1

            total_prod += prod
            total_idle_and_shutdown_mins += idle + shutdown

            name_label = str(key)
            if period == "today":
                name_label = f"{key}:00"
            elif period == "yearly":
                name_label = calendar.month_abbr[key]
            else:
                name_label = f"Day {key}"

            daily_breakdown.append(
                {
                    "day": key,
                    "name": name_label,
                    "production": prod,
                    "idle_minutes": idle,
                    "shutdown_minutes": shutdown,
                    "has_data": has_data,
                }
            )

        return Response(
            {
                "success": True,
                "month_name": (
                    calendar.month_name[month]
                    if period == "monthly"
                    else period.capitalize()
                ),
                "summary": {
                    "total_production": total_prod,
                    "total_idle_hours": round(total_idle_and_shutdown_mins / 60, 1),
                    "days_with_data": days_with_data,
                    "days_in_month": len(expected_keys),
                    "coverage": round(
                        (days_with_data / max(len(expected_keys), 1)) * 100, 1
                    ),
                },
                "daily_breakdown": daily_breakdown,
            }
        )
    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def machine_analysis(request):
    plant = request.GET.get("plant", "plant1")
    machine_no = request.GET.get("machine_no")
    month = int(request.GET.get("month", datetime.now().month))
    year = int(request.GET.get("year", datetime.now().year))
    period = request.GET.get("period", "monthly")
    target_date_str = request.GET.get("date")
    shift = request.GET.get("shift", "fullday")

    table_name, _ = get_plant_table(plant)
    plant_location = get_plant_location_name(plant)

    start_date, end_date, group_by, ideal_group_by = get_time_boundaries(
        year, month, period, target_date_str, shift
    )

    if target_date_str:
        try:
            base = datetime.strptime(target_date_str, "%Y-%m-%d")
            year, month = base.year, base.month
        except ValueError:
            pass

    expected_keys = generate_expected_keys(
        period, start_date, end_date, year, month, shift
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT {group_by} as time_key, SUM(count) as total_prod
                FROM {table_name}
                WHERE machine_no = %s AND timestamp >= %s AND timestamp < %s
                GROUP BY {group_by}
                """,
                [machine_no, start_date, end_date],
            )
            prod_results = cursor.fetchall()

            # FIX: Fetch overlapping multi-day offline segments precisely
            cursor.execute(
                """
                SELECT 
                    machine_no,
                    ideal_mode,
                    (ideal_start_at AT TIME ZONE 'Asia/Kolkata') as start_dt,
                    ideal_time
                FROM live_data.ideal_time_segments_reason
                WHERE machine_no = %s AND plant_location = %s 
                  AND (ideal_start_at AT TIME ZONE 'Asia/Kolkata') < %s
                  AND ((ideal_start_at AT TIME ZONE 'Asia/Kolkata') + (ideal_time * interval '1 second')) > %s
                """,
                [machine_no, plant_location, end_date, start_date],
            )
            idle_segments = cursor.fetchall()

        db_data = {
            key: {"prod": 0, "idle": 0.0, "shutdown": 0.0} for key in expected_keys
        }

        for row in prod_results:
            key = int(row[0]) if row[0] is not None else -1
            if key in db_data:
                db_data[key]["prod"] += row[1] or 0

        # Send raw segments to the Python distributer for accurate time bounding
        distributed_idle = distribute_segments_per_machine(
            idle_segments, start_date, end_date, period, expected_keys
        )

        for key in expected_keys:
            db_data[key]["idle"] = round(distributed_idle[key]["idle"], 2)
            db_data[key]["shutdown"] = round(distributed_idle[key]["shutdown"], 2)

        daily_breakdown = []
        total_prod = 0
        total_idle_mins = 0
        total_shutdown_mins = 0
        active_days = 0

        peak_prod_count = 0
        peak_prod_time = "--:--"
        peak_idle_mins = 0
        peak_idle_time = "--:--"

        for key in expected_keys:
            prod = db_data[key]["prod"]
            idle = db_data[key]["idle"]
            shutdown = db_data[key]["shutdown"]

            has_data = prod > 0 or idle > 0 or shutdown > 0
            if has_data:
                active_days += 1

            total_prod += prod
            total_idle_mins += idle
            total_shutdown_mins += shutdown

            name_label = str(key)
            if period == "today":
                name_label = f"{key}:00"
            elif period == "yearly":
                name_label = calendar.month_abbr[key]
            else:
                name_label = f"Day {key}"

            if prod > peak_prod_count:
                peak_prod_count = prod
                peak_prod_time = name_label

            if idle > peak_idle_mins:
                peak_idle_mins = idle
                peak_idle_time = name_label

            daily_breakdown.append(
                {
                    "day": key,
                    "name": name_label,
                    "production": prod,
                    "idle_minutes": idle,
                    "shutdown_minutes": shutdown,
                    "has_data": has_data,
                    "status": "Active" if has_data else "Offline",
                }
            )

        total_days = max(len(expected_keys), 1)

        return Response(
            {
                "success": True,
                "machine_info": {
                    "machine_no": machine_no,
                    "machine_id": f"M-{str(machine_no).zfill(2)}",
                    "month_name": (
                        calendar.month_name[month]
                        if period == "monthly"
                        else period.capitalize()
                    ),
                    "days_in_month": total_days,
                    "period_type": period,
                },
                "key_insights": {
                    "peak_production": {
                        "count": peak_prod_count,
                        "time": peak_prod_time,
                    },
                    "total_production": total_prod,
                    "peak_idle": {
                        "formatted_time": format_time_duration(peak_idle_mins),
                        "time": peak_idle_time,
                    },
                    "offline_detected": {
                        "formatted_time": format_time_duration(total_shutdown_mins),
                        "raw_mins": total_shutdown_mins,
                    },
                },
                "production_summary": {
                    "total_production": total_prod,
                    "average_daily": (
                        round(total_prod / active_days, 1) if active_days > 0 else 0
                    ),
                },
                "idle_summary": {
                    "total_idle_hours": round(total_idle_mins / 60, 1),
                    "total_shutdown_hours": round(total_shutdown_mins / 60, 1),
                },
                "machine_status": {
                    "active_days": active_days,
                    "inactive_days": total_days - active_days,
                    "active_percentage": round((active_days / total_days) * 100, 1),
                    "status": "Operational" if active_days > 0 else "Offline",
                },
                "daily_breakdown": daily_breakdown,
            }
        )
    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def machine_wise(request):
    plant = request.GET.get("plant", "plant1")
    month = int(request.GET.get("month", datetime.now().month))
    year = int(request.GET.get("year", datetime.now().year))

    table_name, total_machines = get_plant_table(plant)
    plant_location = get_plant_location_name(plant)

    start_date, end_date, _, _ = get_time_boundaries(year, month, "monthly")

    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT machine_no, SUM(count) as total_prod
                FROM {table_name}
                WHERE timestamp >= %s AND timestamp < %s
                GROUP BY machine_no
                """,
                [start_date, end_date],
            )
            prod_results = cursor.fetchall()

            # FIX: Only fetch segments and calculate in Python
            cursor.execute(
                """
                SELECT 
                    machine_no,
                    ideal_mode,
                    (ideal_start_at AT TIME ZONE 'Asia/Kolkata') as start_dt,
                    ideal_time
                FROM live_data.ideal_time_segments_reason
                WHERE plant_location = %s 
                  AND (ideal_start_at AT TIME ZONE 'Asia/Kolkata') < %s
                  AND ((ideal_start_at AT TIME ZONE 'Asia/Kolkata') + (ideal_time * interval '1 second')) > %s
                """,
                [plant_location, end_date, start_date],
            )
            idle_segments = cursor.fetchall()

        db_data = {}
        for row in prod_results:
            m_no = int(row[0])
            db_data[m_no] = {"prod": row[1] or 0, "idle": 0.0, "shutdown": 0.0}

        # Overlap Calculation per Machine
        for row in idle_segments:
            m_no = int(row[0])
            mode = row[1]
            start_dt = row[2]
            duration_sec = row[3]

            if not duration_sec or float(duration_sec) <= 0:
                continue

            start_dt = (
                start_dt.replace(tzinfo=None)
                if getattr(start_dt, "tzinfo", None)
                else start_dt
            )
            end_dt = start_dt + timedelta(seconds=float(duration_sec))

            curr_start = max(start_dt, start_date)
            curr_end = min(end_dt, end_date)

            if curr_start < curr_end:
                overlap_mins = (curr_end - curr_start).total_seconds() / 60.0
                if m_no not in db_data:
                    db_data[m_no] = {"prod": 0, "idle": 0.0, "shutdown": 0.0}

                if mode == "ONLINE":
                    db_data[m_no]["idle"] += overlap_mins
                elif mode == "OFFLINE":
                    db_data[m_no]["shutdown"] += overlap_mins

        # Global Cap for the whole selected period for each Machine
        max_period_mins = (end_date - start_date).total_seconds() / 60.0

        machine_data = []
        for m_no, data in db_data.items():
            total = data["idle"] + data["shutdown"]
            if total > max_period_mins:
                scale = max_period_mins / total
                data["idle"] *= scale
                data["shutdown"] *= scale

            machine_data.append(
                {
                    "machine_no": m_no,
                    "production": data["prod"],
                    "idle_minutes": round(data["idle"], 2),
                    "shutdown_minutes": round(data["shutdown"], 2),
                }
            )

        machine_data = sorted(machine_data, key=lambda x: x["machine_no"])

        return Response({"success": True, "data": machine_data})
    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)


@never_cache
@api_view(["GET"])
def production_history_machine_list(request):
    """
    Return actual machine numbers available for the selected plant.

    Used only by Production History machine selector.

    Example:
        /api/production-history-machines/?plant=plant1
        /api/production-history-machines/?plant=plant2
    """

    try:
        # -----------------------------------------------
        # 1. Get selected plant from frontend
        # -----------------------------------------------
        plant = str(request.GET.get("plant", "plant1")).strip().lower()

        # -----------------------------------------------
        # 2. Validate plant
        # -----------------------------------------------
        if plant not in ["plant1", "plant2"]:
            return Response(
                {
                    "success": False,
                    "error": "plant must be plant1 or plant2",
                },
                status=400,
            )

        # -----------------------------------------------
        # 3. Get correct production table
        # -----------------------------------------------
        table_name, _ = get_plant_table(plant)

        # Converts:
        #
        # plant1 -> Plant 1
        # plant2 -> Plant 2
        #
        plant_location = get_plant_location_name(plant)

        # -----------------------------------------------
        # 4. Read actual machine numbers from DB
        # -----------------------------------------------
        with connection.cursor() as cursor:

            cursor.execute(
                f"""
                SELECT DISTINCT machine_no
                FROM
                (
                    -- Machines existing in production table
                    SELECT
                        TRIM(machine_no::text)::integer AS machine_no

                    FROM {table_name}

                    WHERE
                        machine_no IS NOT NULL

                        AND TRIM(machine_no::text)
                            ~ '^[0-9]+$'


                    UNION


                    -- Machines existing in Ideal history table
                    SELECT
                        machine_no::integer AS machine_no

                    FROM live_data.ideal_time_segments_reason

                    WHERE
                        TRIM(plant_location) = %s

                        AND machine_no IS NOT NULL

                ) AS machine_list

                ORDER BY machine_no ASC
                """,
                [plant_location],
            )

            rows = cursor.fetchall()

        # -----------------------------------------------
        # 5. Convert DB rows into simple number list
        # -----------------------------------------------
        machines = [int(row[0]) for row in rows if row[0] is not None]

        # -----------------------------------------------
        # 6. Send list to React
        # -----------------------------------------------
        return Response(
            {
                "success": True,
                "plant": plant,
                "plant_location": plant_location,
                "count": len(machines),
                "machines": machines,
            }
        )

    except Exception as e:

        traceback.print_exc()

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


@api_view(["POST"])
def log_idle_reason(request):
    """
    Save live idle/offline reason in backend state
    and immediately notify all browsers for that plant.
    """
    print("🟡 IDLE API 1: REQUEST ENTERED", flush=True)

    try:
        data = request.data

        machine_no = data.get("machine_no")
        plant_no = data.get("plant_no")
        category = str(data.get("category", "")).strip()
        reason = str(data.get("reason", "")).strip()
        remarks = str(data.get("remarks", "")).strip()
        machine_status = str(data.get("machine_status", "ONLINE")).strip().upper()

        # -----------------------------
        # 1. Validation
        # -----------------------------
        if not machine_no:
            return Response(
                {
                    "success": False,
                    "error": "machine_no is required",
                },
                status=400,
            )

        if not plant_no:
            return Response(
                {
                    "success": False,
                    "error": "plant_no is required",
                },
                status=400,
            )

        if not category or not reason:
            return Response(
                {
                    "success": False,
                    "error": "category and reason are required",
                },
                status=400,
            )

        try:
            machine_no = int(machine_no)
            plant_no = int(plant_no)
        except (TypeError, ValueError):
            return Response(
                {
                    "success": False,
                    "error": "Invalid machine_no or plant_no",
                },
                status=400,
            )

        # -----------------------------
        # 2. Select correct Plant state
        # -----------------------------
        if plant_no == 1:
            from apps.mqtt.simple_plant1 import (
                PLANT1_EXACT_REQUIREMENT_STATE,
            )

            state_obj = PLANT1_EXACT_REQUIREMENT_STATE
            group_name = "plant1_live_updates"
            plant_location = "Plant 1"

        elif plant_no == 2:
            from apps.mqtt.simple_plant2 import (
                PLANT2_EXACT_REQUIREMENT_STATE,
            )

            state_obj = PLANT2_EXACT_REQUIREMENT_STATE
            group_name = "plant2_live_updates"
            plant_location = "Plant 2"

        else:
            return Response(
                {
                    "success": False,
                    "error": "plant_no must be 1 or 2",
                },
                status=400,
            )

        if state_obj is None:
            return Response(
                {
                    "success": False,
                    "error": "Plant MQTT state is not available",
                },
                status=500,
            )

        # -----------------------------
        # 3. Save reason in backend
        # -----------------------------
        state_obj.set_pending_reason(
            machine_no=machine_no,
            category=category,
            reason=reason,
            remarks=remarks,
        )

        reason_state = "OFFLINE" if machine_status == "OFFLINE" else "IDLE"

        # -----------------------------
        # 4. Notify ALL browsers
        # -----------------------------
        try:
            channel_layer = get_channel_layer()

            if channel_layer:
                async_to_sync(channel_layer.group_send)(
                    group_name,
                    {
                        "type": "send_machine_update",
                        "message": {
                            "event_type": "idle_reason_updated",
                            "plant_no": plant_no,
                            "plant": plant_location,
                            "machine_no": machine_no,
                            "machine_status": machine_status,
                            "reason_state": reason_state,
                            "has_pending_reason": True,
                            "category": category,
                            "reason": reason,
                        },
                    },
                )

                print(
                    f"📡 IDLE REASON WS SENT | "
                    f"{plant_location} | "
                    f"M{machine_no} | "
                    f"{reason_state}"
                )

        except Exception as ws_err:
            print(f"⚠️ Idle Reason WebSocket Error: {ws_err}")

        return Response(
            {
                "success": True,
                "message": (f"Reason saved successfully " f"for Machine {machine_no}"),
                "plant_no": plant_no,
                "machine_no": machine_no,
                "reason_state": reason_state,
                "has_pending_reason": True,
            },
            status=200,
        )

    except Exception as e:
        print(f"❌ API Error in log_idle_reason: {e}")
        traceback.print_exc()

        return Response(
            {
                "success": False,
                "error": str(e),
            },
            status=500,
        )


import json
from django.http import JsonResponse
from .models import PartMaster


@csrf_exempt  # Testing ke liye CSRF disable kiya hai taaki Postman se request directly chali jaye
def bulk_insert_parts(request):
    if request.method == "POST":
        try:
            # Body se JSON data nikalna
            data = json.loads(request.body)
            parts_to_create = []

            for item in data:
                parts_to_create.append(
                    PartMaster(
                        customer_name=item.get("customer_name"),
                        part_name=item.get("part_name"),
                        part_no=item.get("part_no"),
                        part_model=item.get("model"),
                        inspection_data=item.get("inspection_data", []),
                    )
                )

            # Bulk create: fast insertion ke liye
            PartMaster.objects.bulk_create(parts_to_create)

            return JsonResponse(
                {"message": "Master data successfully insert ho gaya bhai!"}, status=201
            )

        except Exception as e:
            return JsonResponse({"error": str(e)}, status=400)

    return JsonResponse({"error": "Only POST method is allowed"}, status=405)


# 1. Sirf unique Customers ki list laane ke liye
def get_unique_customers(request):
    # 'customer_name' ke basis pe unique list nikal rahe hain
    customers = list(
        PartMaster.objects.values_list("customer_name", flat=True).distinct()
    )
    return JsonResponse({"customers": customers})


# 2. Customer select hone par uske parts laane ke liye (UPDATED)
def get_parts_by_customer(request, customer_name):
    # 'part_model' add kiya hai taaki UI mein bracket mein model show ho sake
    parts = list(
        PartMaster.objects.filter(customer_name=customer_name).values(
            "id", "part_name", "part_no", "part_model", "inspection_data"
        )
    )
    return JsonResponse({"parts": parts})


## --- AUTHENTICATION & SECURITY APIs ---
import random
from rest_framework.permissions import IsAuthenticated
from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.mail import send_mail
from django.conf import settings

# 🔥 Import your actual model connected to your database table here
from .models import UserProfile

User = get_user_model()


# ==========================================
# 1. FOR LOGGED-IN USERS (Profile Settings)
# ==========================================
class ChangePasswordView(APIView):
    # This permission ensures the API cannot be accessed without a valid token
    permission_classes = [IsAuthenticated]

    def post(self, request):
        user = request.user

        # 🚨 ADMIN SECURITY LOCK: Admins cannot change their password via this API even when logged in
        if user.is_superuser:
            return Response(
                {
                    "error": "Admin passwords cannot be changed via API. Please contact the System Administrator."
                },
                status=status.HTTP_403_FORBIDDEN,
            )

        old_password = request.data.get("old_password")
        new_password = request.data.get("new_password")

        if not old_password or not new_password:
            return Response(
                {"error": "Both old and new passwords are required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        if not user.check_password(old_password):
            return Response(
                {"error": "Incorrect old password."}, status=status.HTTP_400_BAD_REQUEST
            )

        user.set_password(new_password)
        user.save()

        return Response(
            {"message": "Password updated successfully!"}, status=status.HTTP_200_OK
        )


# ==========================================
# 2. FORGOT PASSWORD - OTP REQUEST (Send to Head)
# ==========================================
# Format: ('department', 'location'): 'Head_Email'
HEAD_MAPPING = {
    ("Production", "Plant 1"): "abhishek.kumar@atomone.in",
    ("Production", "Plant 2"): "ashok.reddy@atomone.in",
    ("QA", "Plant 1"): "Rajesh.dhiman@atomone.in",
    ("QA", "Plant 2"): "head.plant2.qa@atomone.in",
}


class RequestPasswordResetOTPView(APIView):
    permission_classes = []

    def post(self, request):
        username = request.data.get("username")

        if not username:
            return Response(
                {"error": "Username is required."}, status=status.HTTP_400_BAD_REQUEST
            )

        try:
            user = User.objects.get(username=username)
        except User.DoesNotExist:
            return Response(
                {"error": "This username does not exist."},
                status=status.HTTP_404_NOT_FOUND,
            )

        # 🚨 ADMIN SECURITY LOCK
        if user.is_superuser:
            return Response(
                {"error": "Admin passwords cannot be changed via API. Access Denied."},
                status=status.HTTP_403_FORBIDDEN,
            )

        # Fetch User Profile from the database
        try:
            # Use user_id or whatever the relational field is named in your model
            user_profile = UserProfile.objects.get(user_id=user.id)
        except UserProfile.DoesNotExist:
            return Response(
                {"error": "User profile not found in the database."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        user_dept = user_profile.department
        user_plant = user_profile.location

        if not user_dept or not user_plant:
            return Response(
                {"error": f"Department or location is not set for user '{username}'."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        head_email = HEAD_MAPPING.get((user_dept, user_plant))

        if not head_email:
            return Response(
                {
                    "error": f"Head email for {user_dept} and {user_plant} is not configured in the system."
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        otp = str(random.randint(100000, 999999))
        cache_key = f"pwd_reset_otp_{username}"
        cache.set(cache_key, otp, timeout=600)  # 10 mins

        subject = f"🚨 SECURITY: Password Reset Request for {username}"
        message = (
            f"Hello Head,\n\n"
            f"User '{username}' from your department ({user_dept} - {user_plant}) has requested a password reset.\n\n"
            f"🔑 OTP: {otp}\n"
            f"(This OTP is valid for 10 minutes.)\n\n"
            f"If you approve this request, please provide this OTP to the user."
        )

        send_mail(
            subject,
            message,
            settings.EMAIL_HOST_USER,
            [head_email],
            fail_silently=False,
        )

        return Response(
            {
                "message": f"OTP has been successfully sent to your department head ({head_email})."
            },
            status=status.HTTP_200_OK,
        )


# ==========================================
# 3. FORGOT PASSWORD - VERIFY OTP & RESET
# ==========================================
class VerifyOTPAndResetPasswordView(APIView):
    permission_classes = []

    def post(self, request):
        username = request.data.get("username")
        otp_entered = request.data.get("otp")
        new_password = request.data.get("new_password")

        if not all([username, otp_entered, new_password]):
            return Response(
                {"error": "Username, OTP, and New Password are all required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        try:
            user = User.objects.get(username=username)
        except User.DoesNotExist:
            return Response(
                {"error": "User not found."}, status=status.HTTP_404_NOT_FOUND
            )

        # 🚨 ADMIN SECURITY LOCK
        if user.is_superuser:
            return Response(
                {"error": "Action Denied."}, status=status.HTTP_403_FORBIDDEN
            )

        cache_key = f"pwd_reset_otp_{username}"
        saved_otp = cache.get(cache_key)

        if not saved_otp:
            return Response(
                {"error": "OTP has expired or is invalid. Please request a new OTP."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        if str(saved_otp) != str(otp_entered):
            return Response(
                {"error": "Invalid OTP!"}, status=status.HTTP_400_BAD_REQUEST
            )

        # Set new password if OTP matches
        user.set_password(new_password)
        user.save()

        # Security check: remove OTP from cache after one-time use
        cache.delete(cache_key)

        return Response(
            {"message": "Password updated successfully! You can now log in."},
            status=status.HTTP_200_OK,
        )


from django.contrib.auth.models import User
from django.utils.timezone import localtime
from .models import ReportActivityLog, QANotification


from django.utils import timezone


class ApproveReportView(APIView):
    permission_classes = []

    def post(self, request):
        log_id = request.data.get("log_id")
        approver_username = (
            request.data.get("approver_username")
            or request.data.get("approved_by")
            or "Approver"
        )
        remarks = request.data.get("remarks") or request.data.get("remark") or ""

        if not log_id:
            return Response(
                {"error": "log_id is required."}, status=status.HTTP_400_BAD_REQUEST
            )

        try:
            report = ReportActivityLog.objects.get(id=log_id)

            reviewed_at = timezone.localtime(timezone.now()).strftime(
                "%Y-%m-%d %H:%M:%S"
            )

            report.status = f"Approved by {approver_username}"
            report.approved_or_rejected_at = reviewed_at
            report.remarks = remarks
            report.save(update_fields=["status", "approved_or_rejected_at", "remarks"])
            if report.record_id and normalize_report_name(report.report_name) in [
                "machine history card",
                "machine history form",
            ]:
                MachineHistoryCard.objects.filter(id=report.record_id).update(
                    approved_by=approver_username
                )

            QANotification.objects.filter(report_log=report).update(is_read=True)

            return Response(
                {
                    "success": True,
                    "message": f"Report successfully approved by {approver_username}!",
                    "status": report.status,
                    "approved_or_rejected_at": str(reviewed_at),
                    "remarks": remarks,
                },
                status=status.HTTP_200_OK,
            )

        except ReportActivityLog.DoesNotExist:
            return Response(
                {"error": "Report log not found."}, status=status.HTTP_404_NOT_FOUND
            )
        except Exception as e:
            return Response(
                {"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
            )


class RejectReportView(APIView):
    permission_classes = []

    def post(self, request):
        log_id = request.data.get("log_id")
        approver_username = (
            request.data.get("approver_username")
            or request.data.get("rejected_by")
            or "Approver"
        )
        remarks = (
            request.data.get("remarks")
            or request.data.get("remark")
            or request.data.get("rejection_remark")
            or ""
        )

        if not log_id:
            return Response(
                {"error": "log_id is required."}, status=status.HTTP_400_BAD_REQUEST
            )

        if not remarks.strip():
            return Response(
                {"error": "Rejection remark is required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        try:
            report = ReportActivityLog.objects.get(id=log_id)

            reviewed_at = timezone.localtime(timezone.now()).replace(
                microsecond=0, tzinfo=None
            )

            report.status = f"Rejected by {approver_username}"
            report.approved_or_rejected_at = reviewed_at
            report.remarks = remarks
            report.save(update_fields=["status", "approved_or_rejected_at", "remarks"])

            QANotification.objects.filter(report_log=report).update(is_read=True)

            return Response(
                {
                    "success": True,
                    "message": f"Report successfully rejected by {approver_username}!",
                    "status": report.status,
                    "approved_or_rejected_at": str(reviewed_at),
                    "remarks": remarks,
                },
                status=status.HTTP_200_OK,
            )

        except ReportActivityLog.DoesNotExist:
            return Response(
                {"error": "Report log not found."}, status=status.HTTP_404_NOT_FOUND
            )
        except Exception as e:
            return Response(
                {"error": str(e)}, status=status.HTTP_500_INTERNAL_SERVER_ERROR
            )


from api.services.report_registry import get_route_config, normalize_report_name


def resolve_hub_from_department(department_name):
    text = str(department_name or "").lower()

    if "production" in text:
        return "production-hub"

    if "qa" in text or "quality" in text:
        return "qa-hub"

    if "maintenance" in text:
        return "maintenance-hub"

    return ""


class GetQANotificationsView(APIView):
    def get(self, request, username):
        try:
            user = User.objects.get(username=username)

            notifications = (
                QANotification.objects.filter(user=user, is_read=False)
                .select_related("report_log")
                .order_by("-created_at")
            )

            notifications_data = []

            for n in notifications:
                log = n.report_log

                route_config = get_route_config(log.report_name) if log else {}

                department_name = log.department_name if log else ""
                report_name = log.report_name if log else ""

                notifications_data.append(
                    {
                        "id": n.id,
                        "message": n.message,
                        "time": timezone.localtime(n.created_at).strftime(
                            "%d-%b-%Y %I:%M %p"
                        ),
                        "report_log_id": log.id if log else None,
                        "report_name": report_name,
                        "department_name": department_name,
                        # These are route values derived from report_name/department_name.
                        # They are NOT database columns now.
                        "formRoute": route_config.get("form_key", ""),
                        "hub": resolve_hub_from_department(department_name)
                        or route_config.get("hub", ""),
                        "submitted_by": log.username if log else "",
                    }
                )

            return Response(
                {"success": True, "notifications": notifications_data}, status=200
            )

        except User.DoesNotExist:
            return Response(
                {"success": False, "error": "User not found", "notifications": []},
                status=404,
            )

        except Exception as e:
            return Response(
                {"success": False, "error": str(e), "notifications": []}, status=500
            )


# ==============================================================================
# 🏭 ENTERPRISE DYNAMIC ROUTING (LOCATION + DEPARTMENT AWARE)
# ==============================================================================


from django.contrib.auth.models import User
from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework import status

from api.services.report_logging import auto_log_report
from api.services.report_registry import get_route_config


def get_user_profile_obj(user_obj):
    try:
        return user_obj.userprofile
    except Exception:
        pass

    try:
        return user_obj.profile
    except Exception:
        pass

    return None


def get_target_group_from_department(department):
    dept = str(department or "").strip().lower()

    if dept in ["qa", "quality"]:
        return "Quality_Approvers"

    if dept == "production":
        return "Production_Approvers"

    if dept == "maintenance":
        return "Maintenance_Approvers"

    return None


class SaveReportLogView(APIView):
    permission_classes = []

    def post(self, request):
        username = request.data.get("username")
        report_name = request.data.get("report_name")
        record_id = request.data.get("record_id")

        if not username or not report_name:
            return Response(
                {"error": "username and report_name are required."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        user_obj = User.objects.filter(username=username).first()

        if not user_obj:
            return Response(
                {"error": f"User '{username}' not found."},
                status=status.HTTP_404_NOT_FOUND,
            )

        profile = get_user_profile_obj(user_obj)

        if not profile:
            return Response(
                {"error": f"User profile not found for '{username}'."},
                status=status.HTTP_400_BAD_REQUEST,
            )

        location = str(getattr(profile, "location", "") or "").strip()
        department = str(getattr(profile, "department", "") or "").strip()

        if not location or not department:
            return Response(
                {
                    "error": (
                        f"Location/Department missing for user '{username}'. "
                        "Set it in Django Admin."
                    )
                },
                status=status.HTTP_400_BAD_REQUEST,
            )

        # ✅ IMPORTANT FIX
        # Frontend value ignore karo. Backend user profile se plant banayega.
        department_name = f"{location} ({department})"

        route_config = get_route_config(report_name)

        target_group = get_target_group_from_department(department) or route_config.get(
            "target_group"
        )

        log = auto_log_report(
            username=username,
            report_name=report_name,
            record_id=record_id,
            department_name=department_name,
            target_group=target_group,
        )

        if not log:
            return Response(
                {"error": "Activity log failed. Check backend console."},
                status=status.HTTP_500_INTERNAL_SERVER_ERROR,
            )

        return Response(
            {
                "success": True,
                "message": "Activity log and notification created successfully.",
                "log_id": log.id,
                "department_name": department_name,
                "target_group": target_group,
                "form_key": route_config.get("form_key", ""),
                "hub": route_config.get("hub", ""),
            },
            status=status.HTTP_201_CREATED,
        )


from rest_framework.parsers import MultiPartParser, FormParser, JSONParser

from .serializers import UserDepartmentProfileSerializer


class CurrentUserProfileView(APIView):
    permission_classes = [IsAuthenticated]
    parser_classes = [MultiPartParser, FormParser, JSONParser]

    def get(self, request):
        profile = self.get_object()

        serializer = UserDepartmentProfileSerializer(
            profile, context={"request": request}
        )

        return Response(serializer.data)

    def patch(self, request):
        profile = self.get_object()

        serializer = UserDepartmentProfileSerializer(
            profile, data=request.data, partial=True, context={"request": request}
        )

        if serializer.is_valid():
            serializer.save()
            return Response(serializer.data)

        return Response(serializer.errors, status=400)

    def get_object(self):

        profile, created = UserProfile.objects.get_or_create(user=self.request.user)
        return profile


@api_view(["GET"])
def get_department_stats(request):
    # ── 1. GET THE USERNAME OF THE VIEWER FROM FRONTEND ──
    viewer_username = request.GET.get("username")

    if not viewer_username:
        return Response(
            {"error": "Username is required to fetch stats."},
            status=status.HTTP_400_BAD_REQUEST,
        )

    try:
        user_obj = User.objects.get(username=viewer_username)
    except User.DoesNotExist:
        return Response(
            {"error": f"User '{viewer_username}' not found in database."},
            status=status.HTTP_404_NOT_FOUND,
        )

    # ── 2. EXTRACT PLANT FROM THE VIEWER'S PROFILE ──
    user_location = None
    user_department = None

    try:
        profile = getattr(user_obj, "userprofile", getattr(user_obj, "profile", None))
        if profile:
            user_location = str(getattr(profile, "location", "")).strip()
            user_department = str(getattr(profile, "department", "")).strip()
    except Exception as e:
        print(f" Profile check exception for {viewer_username}: {e}")

    if not user_location or not user_department:
        return Response(
            {
                "error": f"Validation Error: User '{viewer_username}' lacks valid Location or Department in Admin."
            },
            status=status.HTTP_400_BAD_REQUEST,
        )

    # ── 3. ROLE-BASED ACCESS CONTROL (Admin vs Head vs Engineer) ──
    print(f" DEBUG: Checking roles for user -> {viewer_username}")

    # Case A: Admin (Superuser ya All access)
    if (
        user_obj.is_superuser
        or user_department.lower() == "all"
        or user_location.lower() == "all"
    ):
        print(f" STATUS: {viewer_username} is an ADMIN (Showing Everything)")
        logs = ReportActivityLog.objects.all()

    # Case B: Head/Approver (If the user belongs to any Approver group)
    elif user_obj.groups.filter(name__icontains="Approvers").exists():
        target_department = f"{user_location} ({user_department})"
        print(f" STATUS: {viewer_username} is a HEAD for {target_department}")
        logs = ReportActivityLog.objects.filter(
            department_name__icontains=target_department
        )

    # Case C: Engineer
    else:
        print(f" STATUS: {viewer_username} is an ENGINEER (Showing only own data)")
        #  MAIN FIX: Sirf us operator ka khud ka data nikalenge
        logs = ReportActivityLog.objects.filter(username=viewer_username)

    # ── 4. DATA FORMATTING & DYNAMIC HEAD DETECTION ──
    user_data_dict = {}
    dynamic_head_cache = {}

    for log in logs:
        raw_username = log.username
        db_department = log.department_name

        # Dynamic Head Detection
        if db_department not in dynamic_head_cache:
            head_name = "Admin (Head)"
            try:
                if "(" in db_department and ")" in db_department:
                    loc_part = db_department.split("(")[0].strip()
                    dept_part = db_department.split("(")[1].replace(")", "").strip()

                    target_group = f"{dept_part}_Approvers"
                    target_loc_code = loc_part.replace(" ", "").lower()

                    approvers = User.objects.filter(groups__name=target_group)

                    for approver in approvers:
                        profile = getattr(
                            approver, "userprofile", getattr(approver, "profile", None)
                        )
                        if profile and getattr(profile, "location", None):
                            approver_loc_code = (
                                str(profile.location).strip().replace(" ", "").lower()
                            )

                            if approver_loc_code == target_loc_code:
                                head_name = f"{approver.username.split('@')[0]} (Head)"
                                break
            except Exception as e:
                pass

            dynamic_head_cache[db_department] = head_name

        actual_head_name = dynamic_head_cache[db_department]

        # Formatting user dict (Removing '@')
        if raw_username not in user_data_dict:
            user_data_dict[raw_username] = {
                "user_id": raw_username,
                "username": raw_username.split("@")[0],
                "filled": 0,
                "approved": 0,
                "pending": 0,
                "rejected": 0,
                "head": actual_head_name,
                "reportsList": [],
            }

        db_status = log.status.strip().lower() if log.status else "in progress"

        if "approved" in db_status:
            display_status = "Approved"
            user_data_dict[raw_username]["approved"] += 1

        elif "rejected" in db_status:
            display_status = "Rejected"
            user_data_dict[raw_username]["rejected"] += 1
        else:
            display_status = "Pending"
            user_data_dict[raw_username]["pending"] += 1

        user_data_dict[raw_username]["filled"] += 1

        report_display_id = str(log.record_id) if log.record_id else "N/A"

        if log.timestamp:
            ts = (
                datetime.fromisoformat(str(log.timestamp))
                if isinstance(log.timestamp, str)
                else log.timestamp
            )
            formatted_date = ts.strftime("%d-%b-%Y")
        else:
            formatted_date = ""

        user_data_dict[raw_username]["reportsList"].append(
            {
                "id": report_display_id,
                "record_id": report_display_id,  # 🔥 Safety ke liye purani key
                "activity_log_id": log.id,  # 🔥 NAYI KEY: Backend ab properly 308 (Log ID) bhejega
                "name": log.report_name,
                "date": formatted_date,
                "status": display_status,
            }
        )

    response_data = list(user_data_dict.values())
    return Response(response_data)


# ==========================================================
# ATTENDANCE SECTION V2 - paste in views.py
# Required imports at top of views.py:
# from rest_framework.decorators import api_view
# from rest_framework.response import Response
# from django.db import connections
# from datetime import datetime, timedelta, time
# ==========================================================

DEPARTMENT_MAP = {
    "001": "HR & Admin",
    "002": "Accounts",
    "003": "Dispatch",
    "004": "Maintenance",
    "005": "Tool Room",
    "006": "Quality",
    "007": "Production",
    "008": "NPD",
    "009": "CNC",
    "010": "IOT Dev",
    "011": "R&D",
    "013": "Design",
    "014": "QMS",
    "015": "Weld Shop",
}

DAY_SHIFT_START = dt_time(8, 30)
DAY_SHIFT_END = dt_time(17, 30)
LATE_GRACE_MINUTES = 10
GATE_PASS_LIMIT_MINUTES = 120
HALF_DAY_MIN_WORK_MINUTES = 270


def clean_sql_value(value):
    if value is None:
        return ""
    return str(value).strip()


def row_get(row, key, default=None):
    if key in row:
        return row.get(key, default)

    key_lower = key.lower()
    for k, v in row.items():
        if str(k).lower() == key_lower:
            return v
    return default


def serialize_sql_value(value):
    if value is None:
        return None
    if hasattr(value, "strftime"):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return clean_sql_value(value)


def get_raw_master(row):
    raw = {}
    for key, value in row.items():
        key_text = str(key)
        if (
            key_text.startswith("att")
            or key_text.startswith("life")
            or key_text.startswith("month")
        ):
            continue
        raw[key] = serialize_sql_value(value)
    return raw


def plant_to_company_code(plant):
    plant = clean_sql_value(plant)
    if plant in ["Plant 1", "plant_1", "1", "001"]:
        return "001"
    if plant in ["Plant 2", "plant_2", "2", "002"]:
        return "002"
    return ""


def company_code_to_plant(company_code):
    code = clean_sql_value(company_code).zfill(3)
    if code == "001":
        return "Plant 1"
    if code == "002":
        return "Plant 2"
    return "Unknown"


def get_department_name(code):
    code = clean_sql_value(code).zfill(3)
    return DEPARTMENT_MAP.get(code, f"Dept {code}" if code else "--")


def get_numeric_paycode(paycode):
    value = clean_sql_value(paycode).upper()
    if value.startswith("E"):
        return None
    digits = "".join(ch for ch in value if ch.isdigit())
    if not digits:
        return None
    try:
        return int(digits.lstrip("0") or "0")
    except Exception:
        return None


def classify_employee_type_and_vendor(paycode, company_code):
    """
    E / EE series = Office Employee.
    Numeric worker series = Worker.
    Vendor name only for vendor workers.
    """
    paycode_clean = clean_sql_value(paycode).upper()
    plant = company_code_to_plant(company_code)
    number_code = get_numeric_paycode(paycode_clean)

    if paycode_clean.startswith("E"):
        return "Employee", "Office Employee", ""

    if number_code is None:
        return "Worker", "Company Worker", ""

    if plant == "Plant 1":
        if 24000 <= number_code <= 24999:
            return "Worker", "Vendor Worker", "Shiv"
        if 22000 <= number_code <= 22999:
            return "Worker", "Vendor Worker", "Unati"
        if 21000 <= number_code <= 21999:
            return "Worker", "Vendor Worker", "Abhishek"
        if 20000 <= number_code <= 20999:
            return "Worker", "Vendor Worker", "VVMS"
        if 2000 <= number_code <= 2999:
            return "Worker", "Company Worker", ""
        return "Worker", "Company Worker", ""

    if plant == "Plant 2":
        if 18000 <= number_code <= 18999:
            return "Worker", "Vendor Worker", "Abhishek"
        if 17000 <= number_code <= 17999:
            return "Worker", "Vendor Worker", "VVMS"
        if 16000 <= number_code <= 16999:
            return "Worker", "Vendor Worker", "Shiv"
        if 14000 <= number_code <= 14999:
            return "Worker", "Vendor Worker", "Unati"
        if 4000 <= number_code <= 4999:
            return "Worker", "Vendor Worker", "VVMS"
        if 7000 <= number_code <= 7999:
            return "Worker", "Vendor Worker", "VVMS"
        if 1000 <= number_code <= 1999:
            return "Worker", "Company Worker", ""
        return "Worker", "Company Worker", ""

    return "Worker", "Company Worker", ""


def get_display_designation(row, employee_type, department):
    designation = clean_sql_value(row_get(row, "DESIGNATION"))
    if designation:
        return designation
    if employee_type == "Employee":
        return department or "Office Employee"
    return "Worker"


def format_att_time(value):
    if not value:
        return "--"
    try:
        return value.strftime("%I:%M %p").lstrip("0")
    except Exception:
        return str(value)


def format_att_date(value):
    if not value:
        return "--"
    try:
        return value.strftime("%d %b %Y")
    except Exception:
        return str(value)


def format_api_date(value):
    if not value:
        return None
    try:
        return value.strftime("%Y-%m-%d")
    except Exception:
        return str(value)


def number_value(value):
    try:
        return float(value or 0)
    except Exception:
        return 0


def minutes_to_working_hours(value):
    minutes = int(number_value(value))
    if minutes <= 0:
        return "--"
    hours = minutes // 60
    mins = minutes % 60
    return f"{hours}h {mins:02d}m"


def minutes_to_total_hours(value):
    minutes = int(number_value(value))
    hours = minutes // 60
    mins = minutes % 60
    return {"minutes": minutes, "label": f"{hours}h {mins:02d}m"}


def safe_datetime(value):
    if not value:
        return None
    if hasattr(value, "date") and hasattr(value, "time"):
        return value
    return None


def minutes_between(start_dt, end_dt):
    try:
        if not start_dt or not end_dt:
            return 0
        if end_dt < start_dt:
            end_dt = end_dt + timedelta(days=1)
        return int((end_dt - start_dt).total_seconds() // 60)
    except Exception:
        return 0


def calculate_late_minutes(punch_in, shift_start):
    db_late = number_value(
        shift_start.get("late") if isinstance(shift_start, dict) else None
    )
    if db_late > 0:
        return int(db_late)
    return 0


def get_late_minutes(row, prefix="att"):
    db_late = int(number_value(row_get(row, f"{prefix}LateArrival")))
    if db_late > 0:
        return db_late

    punch_in = safe_datetime(row_get(row, f"{prefix}In1"))
    shift_start = safe_datetime(row_get(row, f"{prefix}ShiftStartTime"))

    if not punch_in:
        return 0

    # If shift start is missing, use standard office shift 08:30.
    if not shift_start:
        shift_start = datetime.combine(punch_in.date(), DAY_SHIFT_START)

    if punch_in <= shift_start:
        return 0

    return minutes_between(shift_start, punch_in)


def get_worked_minutes(row, prefix="att"):
    hours_worked = int(number_value(row_get(row, f"{prefix}HoursWorked")))
    if hours_worked > 0:
        return hours_worked

    punch_in = safe_datetime(row_get(row, f"{prefix}In1"))
    out_time = safe_datetime(row_get(row, f"{prefix}Out2")) or safe_datetime(
        row_get(row, f"{prefix}Out1")
    )
    return minutes_between(punch_in, out_time)


def has_any_punch(row, prefix="att"):
    return bool(
        row_get(row, f"{prefix}In1")
        or row_get(row, f"{prefix}In2")
        or row_get(row, f"{prefix}Out1")
        or row_get(row, f"{prefix}Out2")
    )


def get_fe_status(row, prefix="att"):
    """
    Final rule:
    - ABSENT only when no punch in/out exists.
    - If punch exists, do not mark absent just because raw STATUS says A.
    - Late/Gate Pass/Half Day are based on shift 08:30 and attendance gap.
    """
    raw_status = clean_sql_value(row_get(row, f"{prefix}Status")).upper()
    leave_value = number_value(row_get(row, f"{prefix}LeaveValue"))
    holiday_value = number_value(row_get(row, f"{prefix}HolidayValue"))
    wo_value = number_value(row_get(row, f"{prefix}WoValue"))

    punch_available = has_any_punch(row, prefix)

    if not punch_available:
        if leave_value > 0 or raw_status.startswith("L"):
            return "ON LEAVE"
        if holiday_value > 0 or raw_status in ["HLD", "H", "HOLIDAY"]:
            return "HOLIDAY"
        if wo_value > 0 or raw_status in ["WO", "WEEK OFF", "WEEKOFF"]:
            return "WEEK OFF"
        return "ABSENT"

    late_minutes = get_late_minutes(row, prefix)
    worked_minutes = get_worked_minutes(row, prefix)

    if worked_minutes and worked_minutes < HALF_DAY_MIN_WORK_MINUTES:
        return "HALF DAY"

    if late_minutes > GATE_PASS_LIMIT_MINUTES:
        return "HALF DAY"

    if late_minutes > LATE_GRACE_MINUTES:
        return "GATE PASS"

    if late_minutes > 0:
        return "LATE"

    return "PRESENT"


def get_status_type(status):
    value = clean_sql_value(status).upper()
    if value == "PRESENT":
        return "success"
    if value in ["LATE", "GATE PASS", "HALF DAY"]:
        return "warning"
    if value == "ABSENT":
        return "danger"
    return "info"


def get_status_remark(row, prefix="att"):
    status = get_fe_status(row, prefix)
    late_minutes = get_late_minutes(row, prefix)

    if status == "LATE" and late_minutes:
        return f"Late {late_minutes}m"
    if status == "GATE PASS" and late_minutes:
        return f"Gate pass {late_minutes}m"
    if status == "HALF DAY" and late_minutes:
        return f"Half day gap {late_minutes}m"
    return None


def get_fe_shift(shift_start, employee_type="Worker"):
    if employee_type == "Employee":
        return "Day"
    if not shift_start:
        return "Day"
    try:
        hour = shift_start.hour
        if 5 <= hour < 18:
            return "Day"
        return "Night"
    except Exception:
        return "Day"


def get_today_dt():
    return datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)


def get_month_range(selected_date):
    selected_dt = datetime.strptime(selected_date, "%Y-%m-%d")
    today_dt = get_today_dt()
    if selected_dt > today_dt:
        selected_dt = today_dt

    month_start = selected_dt.replace(day=1)
    if month_start.month == 12:
        next_month = month_start.replace(year=month_start.year + 1, month=1)
    else:
        next_month = month_start.replace(month=month_start.month + 1)

    return selected_dt, month_start, next_month, today_dt


def build_full_employee_row(row):
    paycode = clean_sql_value(row_get(row, "PAYCODE"))
    company_code = clean_sql_value(row_get(row, "COMPANYCODE")).zfill(3)

    employee_type, worker_category, vendor_name = classify_employee_type_and_vendor(
        paycode, company_code
    )
    department_name = get_department_name(row_get(row, "DEPARTMENTCODE"))
    display_designation = get_display_designation(row, employee_type, department_name)

    active = clean_sql_value(row_get(row, "ACTIVE")).upper()
    is_active = active == "Y"

    shift_start = row_get(row, "attShiftStartTime")
    shift_end = row_get(row, "attShiftEndTime")
    out_time = row_get(row, "attOut2") or row_get(row, "attOut1")

    if employee_type == "Employee":
        shift_start_label = "8:30 AM"
        shift_end_label = "5:30 PM"
    else:
        shift_start_label = format_att_time(shift_start)
        shift_end_label = format_att_time(shift_end)

    month_total_days = int(number_value(row_get(row, "monthTotalDays")))
    month_present_days = int(number_value(row_get(row, "monthPresentDays")))
    month_absent_days = int(number_value(row_get(row, "monthAbsentDays")))
    month_leave_days = int(number_value(row_get(row, "monthLeaveDays")))
    month_holiday_days = int(number_value(row_get(row, "monthHolidayDays")))
    month_weekoff_days = int(number_value(row_get(row, "monthWeekOffDays")))
    month_late_days = int(number_value(row_get(row, "monthLateDays")))
    month_gate_pass_days = int(number_value(row_get(row, "monthGatePassDays")))
    month_half_days = int(number_value(row_get(row, "monthHalfDays")))
    month_worked_minutes = int(number_value(row_get(row, "monthTotalWorkedMinutes")))
    month_percentage = (
        round((month_present_days / month_total_days) * 100, 1)
        if month_total_days
        else 0
    )

    life_total_days = int(number_value(row_get(row, "lifeTotalDays")))
    life_present_days = int(number_value(row_get(row, "lifePresentDays")))
    life_absent_days = int(number_value(row_get(row, "lifeAbsentDays")))
    life_percentage = (
        round((life_present_days / life_total_days) * 100, 1) if life_total_days else 0
    )

    status = get_fe_status(row, "att")

    return {
        "id": paycode,
        "paycode": paycode,
        "name": clean_sql_value(row_get(row, "EMPNAME")),
        "designation": display_designation,
        "department": department_name,
        "departmentCode": clean_sql_value(row_get(row, "DEPARTMENTCODE")).zfill(3),
        "employeeType": employee_type,
        "typeDisplay": (
            "Office Employee" if employee_type == "Employee" else worker_category
        ),
        "workerCategory": worker_category,
        "vendorName": vendor_name,
        "plant": company_code_to_plant(company_code),
        "companyCode": company_code,
        "shift": get_fe_shift(shift_start, employee_type),
        "inTime": format_att_time(row_get(row, "attIn1")),
        "outTime": format_att_time(out_time),
        "workingHours": minutes_to_working_hours(row_get(row, "attHoursWorked")),
        "status": status,
        "attendancePercentage": month_percentage,
        "avatar": "/default-avatar.png",
        "active": active,
        "isActive": is_active,
        "activeText": "Active" if is_active else "Inactive",
        "cardNo": clean_sql_value(row_get(row, "PRESENTCARDNO")),
        "dateOfJoining": format_att_date(row_get(row, "DateOFJOIN")),
        "joiningDate": format_att_date(row_get(row, "DateOFJOIN")),
        "dateOfBirth": format_att_date(row_get(row, "DateOFBIRTH")),
        "guardianName": clean_sql_value(row_get(row, "GUARDIANNAME")),
        "gender": clean_sql_value(row_get(row, "SEX")),
        "qualification": clean_sql_value(row_get(row, "QUALIFICATION")),
        "address": clean_sql_value(row_get(row, "ADDRESS1")),
        "address2": clean_sql_value(row_get(row, "ADDRESS2")),
        "telephone": clean_sql_value(row_get(row, "TELEPHONE1")),
        "mobile": clean_sql_value(row_get(row, "MobileNo")),
        "email": clean_sql_value(row_get(row, "Email"))
        or clean_sql_value(row_get(row, "E_MAIL1")),
        "leavingDate": format_att_date(row_get(row, "Leavingdate")),
        "todayAttendance": {
            "date": format_att_date(row_get(row, "attDateOffice")),
            "shiftStart": shift_start_label,
            "shiftEnd": shift_end_label,
            "punchIn": format_att_time(row_get(row, "attIn1")),
            "punchOut": format_att_time(out_time),
            "hoursWorked": minutes_to_working_hours(row_get(row, "attHoursWorked")),
            "rawStatus": clean_sql_value(row_get(row, "attStatus")),
            "status": status,
            "lateMinutes": get_late_minutes(row, "att"),
            "remark": get_status_remark(row, "att"),
        },
        "monthlyAttendance": {
            "totalDays": month_total_days,
            "presentDays": month_present_days,
            "absentDays": month_absent_days,
            "leaveDays": month_leave_days,
            "holidayDays": month_holiday_days,
            "weekOffDays": month_weekoff_days,
            "lateDays": month_late_days,
            "gatePassDays": month_gate_pass_days,
            "halfDays": month_half_days,
            "totalWorking": minutes_to_total_hours(month_worked_minutes),
            "attendancePercentage": month_percentage,
        },
        "attendanceFromJoining": {
            "totalDays": life_total_days,
            "presentDays": life_present_days,
            "absentDays": life_absent_days,
            "attendancePercentage": life_percentage,
        },
        "rawMaster": get_raw_master(row),
    }


def summarize_history_records(records):
    total = len(records)
    present = late = gate_pass = half_day = absent = leave = holiday = weekoff = 0
    total_worked = 0

    for row in records:
        status = get_fe_status(row, "att")
        total_worked += get_worked_minutes(row, "att")

        if status == "PRESENT":
            present += 1
        elif status == "LATE":
            late += 1
            present += 1
        elif status == "GATE PASS":
            gate_pass += 1
            present += 1
        elif status == "HALF DAY":
            half_day += 1
            present += 0.5
        elif status == "ABSENT":
            absent += 1
        elif status == "ON LEAVE":
            leave += 1
        elif status == "HOLIDAY":
            holiday += 1
        elif status == "WEEK OFF":
            weekoff += 1

    percentage = round((present / total) * 100, 1) if total else 0

    return {
        "totalDays": total,
        "presentDays": int(present) if float(present).is_integer() else present,
        "absentDays": absent,
        "leaveDays": leave,
        "holidayDays": holiday,
        "weekOffDays": weekoff,
        "lateDays": late,
        "gatePassDays": gate_pass,
        "halfDays": half_day,
        "totalWorking": minutes_to_total_hours(total_worked),
        "attendancePercentage": percentage,
    }


def records_to_history(records):
    history = []
    for row in records:
        out_time = row_get(row, "attOut2") or row_get(row, "attOut1")
        status = get_fe_status(row, "att")
        history.append(
            {
                "date": format_att_date(row_get(row, "attDateOffice")),
                "displayDate": format_att_date(row_get(row, "attDateOffice")),
                "inTime": (
                    None
                    if not row_get(row, "attIn1")
                    else format_att_time(row_get(row, "attIn1"))
                ),
                "outTime": None if not out_time else format_att_time(out_time),
                "hours": (
                    None
                    if not get_worked_minutes(row, "att")
                    else minutes_to_working_hours(get_worked_minutes(row, "att"))
                ),
                "late": get_status_remark(row, "att"),
                "lateMinutes": get_late_minutes(row, "att"),
                "status": status,
                "type": get_status_type(status),
            }
        )
    return history


def get_employee_month_records(paycode, month_start, next_month, today_dt):
    month_end = min(next_month, today_dt + timedelta(days=1))

    with connections["sqlserver_db"].cursor() as cursor:
        cursor.execute(
            """
            SELECT
                DateOFFICE AS attDateOffice,
                SHIFTSTARTTIME AS attShiftStartTime,
                SHIFTENDTIME AS attShiftEndTime,
                HOURSWORKED AS attHoursWorked,
                STATUS AS attStatus,
                SHIFT AS attShift,
                SHIFTATTENDED AS attShiftAttended,
                IN1 AS attIn1,
                IN2 AS attIn2,
                OUT1 AS attOut1,
                OUT2 AS attOut2,
                PRESENTVALUE AS attPresentValue,
                ABSENTVALUE AS attAbsentValue,
                LEAVEVALUE AS attLeaveValue,
                HOLIDAY_VALUE AS attHolidayValue,
                WO_VALUE AS attWoValue,
                LATEARRIVAL AS attLateArrival
            FROM dbo.tblTimeRegister
            WHERE LTRIM(RTRIM(PAYCODE)) = %s
              AND DateOFFICE >= %s
              AND DateOFFICE < %s
            ORDER BY DateOFFICE
        """,
            [paycode, month_start.strftime("%Y-%m-%d"), month_end.strftime("%Y-%m-%d")],
        )
        columns = [col[0] for col in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]


# ==========================================================
# GET /api/attendance/
# ==========================================================
@api_view(["GET"])
def attendance_dashboard(request):
    try:
        plant = request.GET.get("plant", "Plant 1")
        employee_type = request.GET.get("employee_type", "Worker")
        shift_filter = request.GET.get("shift", "Day")
        selected_date = request.GET.get("date") or datetime.now().strftime("%Y-%m-%d")
        active_filter = request.GET.get("active", "Y")

        company_code = plant_to_company_code(plant)
        if not company_code:
            return Response(
                {
                    "success": False,
                    "message": "Invalid plant",
                    "employees": [],
                    "summary": {},
                },
                status=400,
            )

        selected_dt, month_start, next_month, today_dt = get_month_range(selected_date)
        next_day = selected_dt + timedelta(days=1)
        month_end = min(next_month, today_dt + timedelta(days=1))
        selected_date = selected_dt.strftime("%Y-%m-%d")

        where_parts = ["e.COMPANYCODE = %s"]
        where_params = [company_code]

        if clean_sql_value(active_filter).upper() in ["Y", "N"]:
            where_parts.append("e.ACTIVE = %s")
            where_params.append(clean_sql_value(active_filter).upper())

        where_sql = " AND ".join(where_parts)

        query = f"""
            ;WITH life_summary AS (
                SELECT
                    LTRIM(RTRIM(PAYCODE)) AS lifePaycode,
                    COUNT(*) AS lifeTotalDays,
                    SUM(CASE WHEN ISNULL(PRESENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS lifePresentDays,
                    SUM(CASE WHEN ISNULL(ABSENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS lifeAbsentDays
                FROM dbo.tblTimeRegister
                WHERE DateOFFICE <= %s
                GROUP BY LTRIM(RTRIM(PAYCODE))
            ),
            month_summary AS (
                SELECT
                    LTRIM(RTRIM(PAYCODE)) AS monthPaycode,
                    COUNT(*) AS monthTotalDays,
                    SUM(CASE WHEN ISNULL(PRESENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthPresentDays,
                    SUM(CASE WHEN ISNULL(ABSENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthAbsentDays,
                    SUM(CASE WHEN ISNULL(LEAVEVALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthLeaveDays,
                    SUM(CASE WHEN ISNULL(HOLIDAY_VALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthHolidayDays,
                    SUM(CASE WHEN ISNULL(WO_VALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthWeekOffDays,
                    SUM(CASE WHEN ISNULL(LATEARRIVAL, 0) > 0 AND ISNULL(LATEARRIVAL, 0) <= 10 THEN 1 ELSE 0 END) AS monthLateDays,
                    SUM(CASE WHEN ISNULL(LATEARRIVAL, 0) > 10 AND ISNULL(LATEARRIVAL, 0) <= 120 THEN 1 ELSE 0 END) AS monthGatePassDays,
                    SUM(CASE WHEN ISNULL(LATEARRIVAL, 0) > 120 THEN 1 ELSE 0 END) AS monthHalfDays,
                    SUM(ISNULL(HOURSWORKED, 0)) AS monthTotalWorkedMinutes
                FROM dbo.tblTimeRegister
                WHERE DateOFFICE >= %s
                  AND DateOFFICE < %s
                GROUP BY LTRIM(RTRIM(PAYCODE))
            )
            SELECT
                e.*,
                tr.DateOFFICE AS attDateOffice,
                tr.SHIFTSTARTTIME AS attShiftStartTime,
                tr.SHIFTENDTIME AS attShiftEndTime,
                tr.HOURSWORKED AS attHoursWorked,
                tr.STATUS AS attStatus,
                tr.SHIFT AS attShift,
                tr.SHIFTATTENDED AS attShiftAttended,
                tr.IN1 AS attIn1,
                tr.IN2 AS attIn2,
                tr.OUT1 AS attOut1,
                tr.OUT2 AS attOut2,
                tr.PRESENTVALUE AS attPresentValue,
                tr.ABSENTVALUE AS attAbsentValue,
                tr.LEAVEVALUE AS attLeaveValue,
                tr.HOLIDAY_VALUE AS attHolidayValue,
                tr.WO_VALUE AS attWoValue,
                tr.LATEARRIVAL AS attLateArrival,
                ISNULL(ls.lifeTotalDays, 0) AS lifeTotalDays,
                ISNULL(ls.lifePresentDays, 0) AS lifePresentDays,
                ISNULL(ls.lifeAbsentDays, 0) AS lifeAbsentDays,
                ISNULL(ms.monthTotalDays, 0) AS monthTotalDays,
                ISNULL(ms.monthPresentDays, 0) AS monthPresentDays,
                ISNULL(ms.monthAbsentDays, 0) AS monthAbsentDays,
                ISNULL(ms.monthLeaveDays, 0) AS monthLeaveDays,
                ISNULL(ms.monthHolidayDays, 0) AS monthHolidayDays,
                ISNULL(ms.monthWeekOffDays, 0) AS monthWeekOffDays,
                ISNULL(ms.monthLateDays, 0) AS monthLateDays,
                ISNULL(ms.monthGatePassDays, 0) AS monthGatePassDays,
                ISNULL(ms.monthHalfDays, 0) AS monthHalfDays,
                ISNULL(ms.monthTotalWorkedMinutes, 0) AS monthTotalWorkedMinutes
            FROM dbo.TblEmployee e
            LEFT JOIN dbo.tblTimeRegister tr
                ON LTRIM(RTRIM(e.PAYCODE)) = LTRIM(RTRIM(tr.PAYCODE))
               AND tr.DateOFFICE >= %s
               AND tr.DateOFFICE < %s
            LEFT JOIN life_summary ls
                ON LTRIM(RTRIM(e.PAYCODE)) = ls.lifePaycode
            LEFT JOIN month_summary ms
                ON LTRIM(RTRIM(e.PAYCODE)) = ms.monthPaycode
            WHERE {where_sql}
            ORDER BY e.EMPNAME
        """

        params = [
            today_dt.strftime("%Y-%m-%d"),
            month_start.strftime("%Y-%m-%d"),
            month_end.strftime("%Y-%m-%d"),
            selected_dt.strftime("%Y-%m-%d"),
            next_day.strftime("%Y-%m-%d"),
            *where_params,
        ]

        with connections["sqlserver_db"].cursor() as cursor:
            cursor.execute(query, params)
            columns = [col[0] for col in cursor.description]
            rows = [dict(zip(columns, row)) for row in cursor.fetchall()]

        employees = []
        for row in rows:
            emp = build_full_employee_row(row)
            if emp["employeeType"] != employee_type:
                continue
            if emp["shift"] != shift_filter:
                continue
            employees.append(emp)

        summary = {
            "total": len(employees),
            "present": len([x for x in employees if x["status"] == "PRESENT"]),
            "absent": len([x for x in employees if x["status"] == "ABSENT"]),
            "leave": len([x for x in employees if x["status"] == "ON LEAVE"]),
            "late": len(
                [
                    x
                    for x in employees
                    if x["status"] in ["LATE", "GATE PASS", "HALF DAY"]
                ]
            ),
            "active": len([x for x in employees if x["isActive"]]),
            "inactive": len([x for x in employees if not x["isActive"]]),
        }

        return Response(
            {
                "success": True,
                "date": selected_date,
                "month": month_start.strftime("%Y-%m"),
                "plant": plant,
                "employee_type": employee_type,
                "shift": shift_filter,
                "active_filter": active_filter,
                "summary": summary,
                "employees": employees,
            }
        )

    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response(
            {
                "success": False,
                "message": str(e),
                "employees": [],
                "summary": {
                    "total": 0,
                    "present": 0,
                    "absent": 0,
                    "leave": 0,
                    "late": 0,
                    "active": 0,
                    "inactive": 0,
                },
            },
            status=500,
        )


# ==========================================================
# GET /api/attendance/employees-master/
# ==========================================================
@api_view(["GET"])
def attendance_employee_master(request):
    # This endpoint uses the same dashboard logic but without shift/date attendance row requirement.
    # Keep previous employees-master API if already working. Dashboard/profile/calendar are the important updated APIs.
    try:
        plant = request.GET.get("plant", "")
        employee_type = request.GET.get("employee_type", "")
        active_filter = request.GET.get("active", "all")
        selected_date = request.GET.get("date") or datetime.now().strftime("%Y-%m-%d")
        selected_dt, month_start, next_month, today_dt = get_month_range(selected_date)
        month_end = min(next_month, today_dt + timedelta(days=1))

        where_parts = ["1 = 1"]
        where_params = []
        company_code = plant_to_company_code(plant)
        if company_code:
            where_parts.append("e.COMPANYCODE = %s")
            where_params.append(company_code)
        if clean_sql_value(active_filter).upper() in ["Y", "N"]:
            where_parts.append("e.ACTIVE = %s")
            where_params.append(clean_sql_value(active_filter).upper())
        where_sql = " AND ".join(where_parts)

        query = f"""
            ;WITH life_summary AS (
                SELECT LTRIM(RTRIM(PAYCODE)) AS lifePaycode, COUNT(*) AS lifeTotalDays,
                       SUM(CASE WHEN ISNULL(PRESENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS lifePresentDays,
                       SUM(CASE WHEN ISNULL(ABSENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS lifeAbsentDays
                FROM dbo.tblTimeRegister
                WHERE DateOFFICE <= %s
                GROUP BY LTRIM(RTRIM(PAYCODE))
            ),
            month_summary AS (
                SELECT LTRIM(RTRIM(PAYCODE)) AS monthPaycode, COUNT(*) AS monthTotalDays,
                       SUM(CASE WHEN ISNULL(PRESENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthPresentDays,
                       SUM(CASE WHEN ISNULL(ABSENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthAbsentDays,
                       SUM(CASE WHEN ISNULL(LEAVEVALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthLeaveDays,
                       SUM(CASE WHEN ISNULL(HOLIDAY_VALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthHolidayDays,
                       SUM(CASE WHEN ISNULL(WO_VALUE, 0) > 0 THEN 1 ELSE 0 END) AS monthWeekOffDays,
                       SUM(CASE WHEN ISNULL(LATEARRIVAL, 0) > 0 AND ISNULL(LATEARRIVAL, 0) <= 10 THEN 1 ELSE 0 END) AS monthLateDays,
                       SUM(CASE WHEN ISNULL(LATEARRIVAL, 0) > 10 AND ISNULL(LATEARRIVAL, 0) <= 120 THEN 1 ELSE 0 END) AS monthGatePassDays,
                       SUM(CASE WHEN ISNULL(LATEARRIVAL, 0) > 120 THEN 1 ELSE 0 END) AS monthHalfDays,
                       SUM(ISNULL(HOURSWORKED, 0)) AS monthTotalWorkedMinutes
                FROM dbo.tblTimeRegister
                WHERE DateOFFICE >= %s AND DateOFFICE < %s
                GROUP BY LTRIM(RTRIM(PAYCODE))
            )
            SELECT e.*, NULL AS attDateOffice, NULL AS attShiftStartTime, NULL AS attShiftEndTime, NULL AS attHoursWorked,
                   NULL AS attStatus, NULL AS attShift, NULL AS attShiftAttended, NULL AS attIn1, NULL AS attIn2,
                   NULL AS attOut1, NULL AS attOut2, 0 AS attPresentValue, 0 AS attAbsentValue, 0 AS attLeaveValue,
                   0 AS attHolidayValue, 0 AS attWoValue, 0 AS attLateArrival,
                   ISNULL(ls.lifeTotalDays, 0) AS lifeTotalDays, ISNULL(ls.lifePresentDays, 0) AS lifePresentDays,
                   ISNULL(ls.lifeAbsentDays, 0) AS lifeAbsentDays,
                   ISNULL(ms.monthTotalDays, 0) AS monthTotalDays, ISNULL(ms.monthPresentDays, 0) AS monthPresentDays,
                   ISNULL(ms.monthAbsentDays, 0) AS monthAbsentDays, ISNULL(ms.monthLeaveDays, 0) AS monthLeaveDays,
                   ISNULL(ms.monthHolidayDays, 0) AS monthHolidayDays, ISNULL(ms.monthWeekOffDays, 0) AS monthWeekOffDays,
                   ISNULL(ms.monthLateDays, 0) AS monthLateDays, ISNULL(ms.monthGatePassDays, 0) AS monthGatePassDays,
                   ISNULL(ms.monthHalfDays, 0) AS monthHalfDays, ISNULL(ms.monthTotalWorkedMinutes, 0) AS monthTotalWorkedMinutes
            FROM dbo.TblEmployee e
            LEFT JOIN life_summary ls ON LTRIM(RTRIM(e.PAYCODE)) = ls.lifePaycode
            LEFT JOIN month_summary ms ON LTRIM(RTRIM(e.PAYCODE)) = ms.monthPaycode
            WHERE {where_sql}
            ORDER BY e.COMPANYCODE, e.EMPNAME
        """
        params = [
            today_dt.strftime("%Y-%m-%d"),
            month_start.strftime("%Y-%m-%d"),
            month_end.strftime("%Y-%m-%d"),
            *where_params,
        ]
        with connections["sqlserver_db"].cursor() as cursor:
            cursor.execute(query, params)
            columns = [col[0] for col in cursor.description]
            rows = [dict(zip(columns, row)) for row in cursor.fetchall()]

        employees = []
        for row in rows:
            emp = build_full_employee_row(row)
            if employee_type and emp["employeeType"] != employee_type:
                continue
            employees.append(emp)

        return Response(
            {
                "success": True,
                "employees": employees,
                "summary": {
                    "total": len(employees),
                    "active": len([x for x in employees if x["isActive"]]),
                    "inactive": len([x for x in employees if not x["isActive"]]),
                },
            }
        )
    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response(
            {"success": False, "message": str(e), "employees": []}, status=500
        )


# ==========================================================
# GET /api/attendance/employees/<paycode>/
# ==========================================================
@api_view(["GET"])
def attendance_employee_profile(request, paycode):
    try:
        selected_date = request.GET.get("date") or datetime.now().strftime("%Y-%m-%d")
        selected_dt, month_start, next_month, today_dt = get_month_range(selected_date)
        next_day = selected_dt + timedelta(days=1)
        month_end = min(next_month, today_dt + timedelta(days=1))

        query = """
            ;WITH life_summary AS (
                SELECT LTRIM(RTRIM(PAYCODE)) AS lifePaycode, COUNT(*) AS lifeTotalDays,
                       SUM(CASE WHEN ISNULL(PRESENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS lifePresentDays,
                       SUM(CASE WHEN ISNULL(ABSENTVALUE, 0) > 0 THEN 1 ELSE 0 END) AS lifeAbsentDays
                FROM dbo.tblTimeRegister
                WHERE DateOFFICE <= %s
                GROUP BY LTRIM(RTRIM(PAYCODE))
            )
            SELECT e.*,
                   tr.DateOFFICE AS attDateOffice, tr.SHIFTSTARTTIME AS attShiftStartTime, tr.SHIFTENDTIME AS attShiftEndTime,
                   tr.HOURSWORKED AS attHoursWorked, tr.STATUS AS attStatus, tr.SHIFT AS attShift, tr.SHIFTATTENDED AS attShiftAttended,
                   tr.IN1 AS attIn1, tr.IN2 AS attIn2, tr.OUT1 AS attOut1, tr.OUT2 AS attOut2,
                   tr.PRESENTVALUE AS attPresentValue, tr.ABSENTVALUE AS attAbsentValue, tr.LEAVEVALUE AS attLeaveValue,
                   tr.HOLIDAY_VALUE AS attHolidayValue, tr.WO_VALUE AS attWoValue, tr.LATEARRIVAL AS attLateArrival,
                   ISNULL(ls.lifeTotalDays, 0) AS lifeTotalDays, ISNULL(ls.lifePresentDays, 0) AS lifePresentDays,
                   ISNULL(ls.lifeAbsentDays, 0) AS lifeAbsentDays,
                   0 AS monthTotalDays, 0 AS monthPresentDays, 0 AS monthAbsentDays, 0 AS monthLeaveDays,
                   0 AS monthHolidayDays, 0 AS monthWeekOffDays, 0 AS monthLateDays, 0 AS monthGatePassDays,
                   0 AS monthHalfDays, 0 AS monthTotalWorkedMinutes
            FROM dbo.TblEmployee e
            LEFT JOIN dbo.tblTimeRegister tr
                ON LTRIM(RTRIM(e.PAYCODE)) = LTRIM(RTRIM(tr.PAYCODE))
               AND tr.DateOFFICE >= %s
               AND tr.DateOFFICE < %s
            LEFT JOIN life_summary ls ON LTRIM(RTRIM(e.PAYCODE)) = ls.lifePaycode
            WHERE LTRIM(RTRIM(e.PAYCODE)) = %s
        """

        params = [
            today_dt.strftime("%Y-%m-%d"),
            selected_dt.strftime("%Y-%m-%d"),
            next_day.strftime("%Y-%m-%d"),
            paycode,
        ]
        with connections["sqlserver_db"].cursor() as cursor:
            cursor.execute(query, params)
            columns = [col[0] for col in cursor.description]
            row = cursor.fetchone()

        if not row:
            return Response(
                {"success": False, "message": "Employee not found"}, status=404
            )

        emp = build_full_employee_row(dict(zip(columns, row)))
        month_records = get_employee_month_records(
            paycode, month_start, next_month, today_dt
        )
        month_summary = summarize_history_records(month_records)
        month_history = records_to_history(month_records)
        today_status = emp["todayAttendance"]["status"]

        emp["monthlyAttendance"] = month_summary
        emp["attendancePercentage"] = month_summary["attendancePercentage"]

        profile = {
            **emp,
            "manager": "--",
            "shiftTiming": (
                "8:30 AM - 5:30 PM"
                if emp["employeeType"] == "Employee"
                else f"{emp['todayAttendance']['shiftStart']} - {emp['todayAttendance']['shiftEnd']}"
            ),
            "today": {
                "punchIn": None if emp["inTime"] == "--" else emp["inTime"],
                "punchOut": None if emp["outTime"] == "--" else emp["outTime"],
                "workingHours": (
                    None if emp["workingHours"] == "--" else emp["workingHours"]
                ),
                "status": today_status,
                "shiftStart": (
                    "8:30 AM"
                    if emp["employeeType"] == "Employee"
                    else emp["todayAttendance"]["shiftStart"]
                ),
                "shiftEnd": (
                    "5:30 PM"
                    if emp["employeeType"] == "Employee"
                    else emp["todayAttendance"]["shiftEnd"]
                ),
            },
            "machineWorking": None if emp["employeeType"] == "Employee" else None,
            "attendanceHealth": {
                "score": month_summary["attendancePercentage"],
                "totalDays": month_summary["totalDays"],
                "presentDays": month_summary["presentDays"],
                "lateArrivals": month_summary["lateDays"],
                "gatePassDays": month_summary["gatePassDays"],
                "halfDays": month_summary["halfDays"],
                "absentDays": month_summary["absentDays"],
                "previousMonthDifference": 0,
            },
            "history": month_history,
            "shiftInformation": {
                "shift": emp["shift"],
                "timing": (
                    "8:30 AM - 5:30 PM"
                    if emp["employeeType"] == "Employee"
                    else f"{emp['todayAttendance']['shiftStart']} - {emp['todayAttendance']['shiftEnd']}"
                ),
                "breakTime": "Lunch included",
                "gracePeriod": f"{LATE_GRACE_MINUTES} min",
                "weeklyOff": "Sunday",
                "fullDayMinimum": "As per HR rule",
                "halfDayMinimum": "More than 2 hours gap / low working hours",
                "nextShift": {
                    "time": "8:30 AM" if emp["employeeType"] == "Employee" else "--",
                    "date": "Next working day",
                },
            },
            "recentActivity": [
                {
                    "date": "Selected Date",
                    "text": f"Attendance status: {today_status}",
                    "type": get_status_type(today_status),
                },
                {
                    "date": "Selected Date",
                    "text": emp["todayAttendance"].get("remark")
                    or "Punch data checked",
                    "type": get_status_type(today_status),
                },
            ],
        }

        return Response(profile)
    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response({"success": False, "message": str(e)}, status=500)


# ==========================================================
# GET /api/attendance/employees/<paycode>/calendar/
# ==========================================================
@api_view(["GET"])
def attendance_employee_calendar(request, paycode):
    try:
        year = int(request.GET.get("year"))
        month = int(request.GET.get("month"))
        start_date = datetime(year, month, 1)
        if month == 12:
            end_date = datetime(year + 1, 1, 1)
        else:
            end_date = datetime(year, month + 1, 1)

        today_dt = get_today_dt()
        rows = get_employee_month_records(paycode, start_date, end_date, today_dt)
        records = []

        for row in rows:
            out_time = row_get(row, "attOut2") or row_get(row, "attOut1")
            worked_minutes = get_worked_minutes(row, "att")
            records.append(
                {
                    "date": format_api_date(row_get(row, "attDateOffice")),
                    "displayDate": format_att_date(row_get(row, "attDateOffice")),
                    "status": get_fe_status(row, "att"),
                    "punchIn": (
                        None
                        if not row_get(row, "attIn1")
                        else format_att_time(row_get(row, "attIn1"))
                    ),
                    "punchOut": None if not out_time else format_att_time(out_time),
                    "workingHours": (
                        None
                        if not worked_minutes
                        else minutes_to_working_hours(worked_minutes)
                    ),
                    "lateMinutes": get_late_minutes(row, "att"),
                    "remark": get_status_remark(row, "att"),
                }
            )

        return Response(records)
    except Exception as e:
        import traceback

        traceback.print_exc()
        return Response(
            {"success": False, "message": str(e), "records": []}, status=500
        )


@never_cache
@api_view(["GET"])
def machine_tool_and_height_history(request):
    """
    Dedicated Fast API for Tool Change & Shut Height Change History.
    Supports:
      - ?plant_no=2&machine_no=11&days=1  (Today)
      - ?plant_no=2&machine_no=11&days=2  (Last 2 Days)
      - ?plant_no=2&machine_no=11&days=5  (Last 5 Days)
      - ?plant_no=2&machine_no=11&start_date=2026-10-01&end_date=2026-10-06 (Custom Date Range)
    Time Complexity: O(log N) DB Index Seek + O(K) single-pass Python parsing (where K = matched rows).
    """
    try:
        import re
        import pytz
        from datetime import datetime, timedelta, time
        from django.db import connection
        from rest_framework.response import Response

        plant_param = (
            str(request.GET.get("plant_no") or request.GET.get("plant") or "1")
            .strip()
            .lower()
        )
        plant_no = 2 if "2" in plant_param else 1
        machine_no = str(request.GET.get("machine_no", "")).strip()

        if not machine_no:
            return Response(
                {"success": False, "error": "machine_no is required"}, status=400
            )

        ist_tz = pytz.timezone("Asia/Kolkata")
        now_ist = datetime.now(ist_tz)

        # Date / Range Filtering Logic
        days_param = request.GET.get("days", "").strip()
        start_date_str = request.GET.get("start_date", "").strip()
        end_date_str = request.GET.get("end_date", "").strip()
        single_date_str = request.GET.get("date", "").strip()

        if start_date_str and end_date_str:
            s_date = datetime.strptime(start_date_str, "%Y-%m-%d").date()
            e_date = datetime.strptime(end_date_str, "%Y-%m-%d").date()
            start_dt = ist_tz.localize(datetime.combine(s_date, time(0, 0, 0)))
            end_dt = ist_tz.localize(datetime.combine(e_date, time(23, 59, 59)))
            filter_label = f"{start_date_str} to {end_date_str}"
        elif days_param:
            days_int = max(1, int(days_param))
            if days_int == 1:
                # 1 Day = Today from 00:00:00
                start_dt = ist_tz.localize(
                    datetime.combine(now_ist.date(), time(0, 0, 0))
                )
                filter_label = "Today"
            else:
                # Last N days (including today)
                s_date = now_ist.date() - timedelta(days=days_int - 1)
                start_dt = ist_tz.localize(datetime.combine(s_date, time(0, 0, 0)))
                filter_label = f"Last {days_int} Days"
            end_dt = now_ist
        elif single_date_str:
            s_date = datetime.strptime(single_date_str, "%Y-%m-%d").date()
            start_dt = ist_tz.localize(datetime.combine(s_date, time(0, 0, 0)))
            end_dt = ist_tz.localize(datetime.combine(s_date, time(23, 59, 59)))
            filter_label = single_date_str
        else:
            # Default: Today
            start_dt = ist_tz.localize(datetime.combine(now_ist.date(), time(0, 0, 0)))
            end_dt = now_ist
            filter_label = "Today"

        start_str_tz = start_dt.strftime("%Y-%m-%d %H:%M:%S+05:30")
        end_str_tz = end_dt.strftime("%Y-%m-%d %H:%M:%S+05:30")

        data_table = (
            "live_data.plant1_data" if plant_no == 1 else "live_data.plant2_data"
        )

        # Pre-compiled Regex for O(1) parsing speed
        re_from_height = re.compile(r"from\s+([0-9.]+)", re.IGNORECASE)
        re_to_height = re.compile(r"to\s+([0-9.]+)", re.IGNORECASE)

        # In-memory dictionary cache so _tid_payload is called only ONCE per unique tool_id
        tool_meta_cache = {}

        def get_cached_tool_meta(tid):
            if not tid:
                return {}
            if tid not in tool_meta_cache:
                try:
                    meta = _tid_payload(tid) or {}
                except Exception:
                    meta = {}
                meta["tool_id"] = tid
                tool_meta_cache[tid] = meta
            return tool_meta_cache[tid]

        current_tool = {
            "customer": "N/A",
            "customer_name": "N/A",
            "model": "N/A",
            "model_name": "N/A",
            "part_name": "N/A",
            "part_number": "N/A",
            "tool_name": "N/A",
            "tool_id": "N/A",
            "shut_height": "N/A",
        }

        with connection.cursor() as cursor:
            # 1. Fetch Latest Running Tool & Shut Height (Fast LIMIT 1 query)
            cursor.execute(
                f"""
                SELECT LOWER(LEFT(TRIM(tool_id::text), 24)) AS clean_tool_id, shut_height
                FROM {data_table}
                WHERE machine_no = %s
                  AND tool_id IS NOT NULL
                  AND LOWER(LEFT(TRIM(tool_id::text), 24)) ~ '^e2[0-9a-f]{{22}}$'
                  AND LOWER(LEFT(TRIM(tool_id::text), 24)) NOT LIKE 'e000%%'
                ORDER BY timestamp DESC
                LIMIT 1
                """,
                [machine_no],
            )
            live_row = cursor.fetchone()
            if live_row and live_row[0]:
                norm_tid = _normalize_tool_id(live_row[0])
                if norm_tid:
                    current_tool.update(get_cached_tool_meta(norm_tid))
                if live_row[1] is not None:
                    current_tool["shut_height"] = str(live_row[1])

            # 2. Fetch Event Logs in Ascending Order to detect exact Tool Transitions in O(K) single pass
            cursor.execute(
                """
                SELECT id, event_type, timestamp, shift, details
                FROM live_data."Machine_Event_Logs"
                WHERE plant_no = %s
                  AND machine_no = %s
                  AND event_type IN ('TOOL_CHANGE', 'SHUT_HEIGHT_CHANGE')
                  AND timestamp >= %s::timestamp WITH TIME ZONE
                  AND timestamp <= %s::timestamp WITH TIME ZONE
                ORDER BY timestamp ASC
                """,
                [plant_no, machine_no, start_str_tz, end_str_tz],
            )
            rows = cursor.fetchall()

        tool_changes = []
        shut_height_changes = []
        last_seen_tool_id = None

        for row_id, event_type, ts_obj, shift_val, details in rows:
            details_str = str(details or "")

            # Ignore invalid/dummy readings
            if event_type == "SHUT_HEIGHT_CHANGE" and (
                "1.01" in details_str or "0.01" in details_str
            ):
                continue

            if ts_obj.tzinfo is None:
                ts_ist = ist_tz.localize(ts_obj)
            else:
                ts_ist = ts_obj.astimezone(ist_tz)

            extracted_tid = _extract_tool_id_from_text(details_str)
            if extracted_tid and "e000" in extracted_tid.lower():
                extracted_tid = None

            tool_meta = get_cached_tool_meta(extracted_tid) if extracted_tid else {}

            base_event = {
                "id": row_id,
                "timestamp": ts_ist.isoformat(),
                "system_time": ts_ist.strftime("%Y-%m-%d %H:%M:%S"),
                "date": ts_ist.strftime("%Y-%m-%d"),
                "time": ts_ist.strftime("%I:%M %p"),
                "display_time": ts_ist.strftime("%d %b, %I:%M %p"),
                "shift": shift_val or "A",
                "details": details_str,
                **tool_meta,
            }

            # Case A: Explicit TOOL_CHANGE row
            if event_type == "TOOL_CHANGE":
                if not extracted_tid:
                    continue
                if extracted_tid != last_seen_tool_id:
                    tc_event = {
                        **base_event,
                        "type": "TOOL_CHANGE",
                        "title": "Tool Changed",
                        "previous_tool_id": last_seen_tool_id,
                    }
                    tool_changes.append(tc_event)
                    last_seen_tool_id = extracted_tid

            # Case B: SHUT_HEIGHT_CHANGE row
            elif event_type == "SHUT_HEIGHT_CHANGE":
                m_from = re_from_height.search(details_str)
                m_to = re_to_height.search(details_str)
                old_h = m_from.group(1) if m_from else None
                new_h = m_to.group(1) if m_to else None

                sh_event = {
                    **base_event,
                    "type": "SHUT_HEIGHT_CHANGE",
                    "title": "Height Changed",
                    "old_height": old_h,
                    "new_height": new_h,
                    "shut_height": new_h,
                }
                shut_height_changes.append(sh_event)

                # Smart Check: Agar SHUT_HEIGHT_CHANGE ke andar Tool ID change huyi hai
                if extracted_tid and extracted_tid != last_seen_tool_id:
                    prev_meta = (
                        get_cached_tool_meta(last_seen_tool_id)
                        if last_seen_tool_id
                        else {}
                    )
                    prev_name = (
                        prev_meta.get("tool_name")
                        or prev_meta.get("part_name")
                        or last_seen_tool_id
                        or "Previous Tool"
                    )
                    curr_name = (
                        tool_meta.get("tool_name")
                        or tool_meta.get("part_name")
                        or extracted_tid
                    )

                    tc_from_sh = {
                        **base_event,
                        "type": "TOOL_CHANGE",
                        "title": "Tool Active / Changed",
                        "previous_tool_id": last_seen_tool_id,
                        "details": (
                            f"Tool changed from {prev_name} to {curr_name}"
                            if last_seen_tool_id
                            else f"Active Tool: {curr_name}"
                        ),
                        "shut_height": new_h,
                    }
                    tool_changes.append(tc_from_sh)
                    last_seen_tool_id = extracted_tid

        # Latest events sabse upar dikhane ke liye reverse (O(K))
        tool_changes.reverse()
        shut_height_changes.reverse()

        # Agar live table me tool nahi mila, to latest event se fallback lein
        if current_tool["tool_id"] == "N/A" and last_seen_tool_id:
            current_tool.update(get_cached_tool_meta(last_seen_tool_id))

        return Response(
            {
                "success": True,
                "plant_no": plant_no,
                "machine_no": machine_no,
                "filter_label": filter_label,
                "start_date": start_dt.strftime("%Y-%m-%d"),
                "end_date": end_dt.strftime("%Y-%m-%d"),
                "current_tool": current_tool,
                "tool_change_count": len(tool_changes),
                "tool_changes": tool_changes,
                "shut_height_change_count": len(shut_height_changes),
                "shut_height_changes": shut_height_changes,
            }
        )

    except Exception as e:
        return Response({"success": False, "error": str(e)}, status=500)
