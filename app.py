"""
MediStock - Cloud-Based Medical Inventory Management and Automated Stock Monitoring System
Backend implemented in a single Flask module using Amazon DynamoDB, Amazon SNS, and AWS IAM.
"""

from __future__ import annotations

import base64
import hmac
import json
import logging
import os
import re
import secrets
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import wraps
from typing import Any
from urllib.parse import quote, unquote

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash


def load_local_env(env_path: str = ".env") -> None:
    """Load environment variables from .env if python-dotenv is installed or via fallback parser."""
    try:
        from dotenv import load_dotenv  # type: ignore

        load_dotenv(env_path)
        return
    except ImportError:
        pass

    if not os.path.exists(env_path):
        return

    with open(env_path, "r", encoding="utf-8") as env_file:
        for raw_line in env_file:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value


load_local_env(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

# ---------------------------------------------------------------------------
# Logging & Flask Configuration
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("medistock")

app = Flask(__name__)

_configured_secret = os.environ.get("FLASK_SECRET_KEY", "").strip()
_default_placeholder = "replace-with-a-64-char-random-hex-secret-key"
if not _configured_secret or _configured_secret == _default_placeholder:
    _configured_secret = secrets.token_hex(32)
    logger.warning(
        "FLASK_SECRET_KEY is not set or still uses the example placeholder. "
        "Generated an ephemeral key; set FLASK_SECRET_KEY in .env for persistent multi-worker sessions."
    )

app.config["SECRET_KEY"] = _configured_secret
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = (
    os.environ.get("SESSION_COOKIE_SECURE", "False").strip().lower() == "true"
)
app.config["SESSION_TIMEOUT_MINUTES"] = max(
    5, int(os.environ.get("SESSION_TIMEOUT_MINUTES", "30"))
)
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(
    minutes=app.config["SESSION_TIMEOUT_MINUTES"]
)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip() or "us-east-1"
USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "medistock_users").strip()
MEDICINES_TABLE_NAME = os.environ.get("DYNAMODB_MEDICINES_TABLE", "medistock_medicines").strip()
ACTIVITY_TABLE_NAME = os.environ.get("DYNAMODB_ACTIVITY_TABLE", "medistock_activity").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
EXPIRY_WARNING_DAYS = max(1, int(os.environ.get("EXPIRY_WARNING_DAYS", "30")))
PAGE_SIZE = 10

MEDICINE_CATEGORIES = [
    "Antibiotics",
    "Analgesics & Antipyretics",
    "Cardiovascular",
    "Diabetes & Endocrine",
    "Emergency & Critical Care",
    "Gastrointestinal",
    "IV Fluids & Electrolytes",
    "Respiratory",
    "Vaccines & Biologics",
    "Vitamins & Supplements",
    "Other",
]

EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
BATCH_REGEX = re.compile(r"^[A-Za-z0-9._-]{2,40}$")


# ---------------------------------------------------------------------------
# AWS SDK Clients (Uses EC2 IAM Instance Profile automatically)
# ---------------------------------------------------------------------------


def get_dynamodb_resource():
    """Return a Boto3 DynamoDB resource configured for the target AWS region."""
    return boto3.resource("dynamodb", region_name=AWS_REGION)


def get_sns_client():
    """Return a Boto3 SNS client configured for the target AWS region."""
    return boto3.client("sns", region_name=AWS_REGION)


def get_tables():
    """Return DynamoDB Table objects for users, medicines/batches, and activity logs."""
    ddb = get_dynamodb_resource()
    return (
        ddb.Table(USERS_TABLE_NAME),
        ddb.Table(MEDICINES_TABLE_NAME),
        ddb.Table(ACTIVITY_TABLE_NAME),
    )


# ---------------------------------------------------------------------------
# Utility & Data Conversion Helpers
# ---------------------------------------------------------------------------


def utc_now_iso() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def today_utc_date() -> date:
    """Return today's UTC date."""
    return datetime.now(timezone.utc).date()


def decimal_to_native(value: Any) -> Any:
    """Recursively convert DynamoDB Decimal values into int or float for templates and JSON."""
    if isinstance(value, list):
        return [decimal_to_native(item) for item in value]
    if isinstance(value, dict):
        return {k: decimal_to_native(v) for k, v in value.items()}
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)
    return value


def encode_cursor(last_key: dict[str, Any] | None) -> str:
    """Encode a DynamoDB LastEvaluatedKey dictionary into a URL-safe token."""
    if not last_key:
        return ""
    raw = json.dumps(decimal_to_native(last_key), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_cursor(token: str | None) -> dict[str, Any] | None:
    """Decode a URL-safe pagination cursor back into a DynamoDB ExclusiveStartKey."""
    if not token:
        return None
    try:
        raw = base64.urlsafe_b64decode(token.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def parse_positive_int(raw_value: str, field_label: str, allow_zero: bool = True) -> int:
    """Validate and parse an integer form field."""
    try:
        parsed = int(str(raw_value).strip())
    except (ValueError, TypeError):
        raise ValueError(f"{field_label} must be a whole number.")
    if allow_zero and parsed < 0:
        raise ValueError(f"{field_label} cannot be negative.")
    if not allow_zero and parsed <= 0:
        raise ValueError(f"{field_label} must be greater than zero.")
    if parsed > 10_000_000:
        raise ValueError(f"{field_label} exceeds the maximum allowed limit.")
    return parsed


def parse_unit_price(raw_value: str) -> Decimal:
    """Validate and parse a non-negative unit price as Decimal for DynamoDB."""
    cleaned = str(raw_value or "0").strip()
    try:
        price = Decimal(cleaned).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        raise ValueError("Unit price must be a valid decimal number (e.g., 12.50).")
    if price < Decimal("0.00"):
        raise ValueError("Unit price cannot be negative.")
    if price > Decimal("1000000.00"):
        raise ValueError("Unit price exceeds the maximum allowed limit.")
    return price


def parse_expiry_date(raw_value: str) -> str:
    """Validate an ISO YYYY-MM-DD expiry date string."""
    cleaned = str(raw_value or "").strip()
    try:
        datetime.strptime(cleaned, "%Y-%m-%d")
    except ValueError:
        raise ValueError("Expiry date must use YYYY-MM-DD format.")
    return cleaned


def classify_batch_expiry(expiry_str: str, ref_date: date | None = None) -> dict[str, Any]:
    """Return expiry status ('expired', 'expiring_soon', 'valid') and days remaining."""
    ref = ref_date or today_utc_date()
    try:
        exp_date = datetime.strptime(expiry_str, "%Y-%m-%d").date()
    except ValueError:
        return {"status": "expired", "label": "Invalid Date", "days_remaining": -9999}

    delta_days = (exp_date - ref).days
    if delta_days < 0:
        return {
            "status": "expired",
            "label": "Expired",
            "days_remaining": delta_days,
        }
    if delta_days <= EXPIRY_WARNING_DAYS:
        return {
            "status": "expiring_soon",
            "label": "Expiring Soon",
            "days_remaining": delta_days,
        }
    return {
        "status": "valid",
        "label": "Valid",
        "days_remaining": delta_days,
    }


def classify_stock_status(usable_qty: int, min_threshold: int) -> dict[str, str]:
    """Determine medicine stock status from usable (non-expired) quantity vs threshold."""
    if usable_qty <= 0:
        return {"code": "out_of_stock", "label": "Out of Stock"}
    if usable_qty < min_threshold:
        return {"code": "low_stock", "label": "Low Stock"}
    return {"code": "in_stock", "label": "In Stock"}


def format_aws_error(exc: Exception, operation: str) -> str:
    """Return a safe, informative message for AWS SDK errors without leaking credentials."""
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "UnknownError")
        logger.error("AWS ClientError during %s: %s - %s", operation, code, exc)
        if code == "ResourceNotFoundException":
            return f"Required AWS resource not found during {operation}. Verify DynamoDB tables or SNS topic exist in {AWS_REGION}."
        if code in ("AccessDeniedException", "UnauthorizedOperation", "AuthorizationError"):
            return f"AWS IAM permission denied during {operation}. Verify the EC2 IAM instance profile policy."
        if code == "ConditionalCheckFailedException":
            return "The record was modified by another request or already exists. Please refresh and try again."
        return f"AWS service error ({code}) during {operation}. Check application logs for details."
    logger.error("AWS SDK error during %s: %s", operation, exc)
    return f"Unable to connect to AWS services during {operation}. Please check network and IAM configuration."


# ---------------------------------------------------------------------------
# Security: CSRF Protection, Session Timeout & Authorization Decorators
# ---------------------------------------------------------------------------


def get_csrf_token() -> str:
    """Return or generate a per-session CSRF token."""
    token = session.get("csrf_token")
    if not token:
        token = secrets.token_hex(32)
        session["csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals() -> dict[str, Any]:
    """Expose CSRF token, current user session info, and configuration constants to all templates."""
    return {
        "csrf_token": get_csrf_token(),
        "current_user": {
            "email": session.get("user_email"),
            "name": session.get("user_name"),
            "role": session.get("user_role"),
            "department": session.get("user_department"),
            "is_authenticated": bool(session.get("user_email")),
            "is_admin": session.get("user_role") == "admin",
        },
        "aws_region": AWS_REGION,
        "expiry_warning_days": EXPIRY_WARNING_DAYS,
    }


@app.before_request
def enforce_session_and_csrf():
    """Enforce idle session timeout and validate CSRF tokens on all state-changing requests."""
    if request.endpoint == "static":
        return None

    if session.get("user_email"):
        now_ts = time.time()
        last_activity = session.get("last_activity", now_ts)
        timeout_seconds = app.config["SESSION_TIMEOUT_MINUTES"] * 60
        if now_ts - last_activity > timeout_seconds:
            csrf_keep = secrets.token_hex(32)
            session.clear()
            session["csrf_token"] = csrf_keep
            flash("Your session expired due to inactivity. Please sign in again.", "warning")
            return redirect(url_for("login"))
        session["last_activity"] = now_ts
        session.permanent = True

    if request.method in ("POST", "PUT", "PATCH", "DELETE"):
        expected_token = session.get("csrf_token", "")
        submitted_token = request.form.get("csrf_token") or request.headers.get("X-CSRF-Token", "")
        if not expected_token or not submitted_token or not hmac.compare_digest(expected_token, submitted_token):
            logger.warning("CSRF validation failed for %s %s", request.method, request.path)
            abort(403, description="Security token missing or expired. Please reload the page and try again.")
    return None


def login_required(view_func):
    """Require an authenticated user session."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please sign in to access MediStock.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


def admin_required(view_func):
    """Require an authenticated user with the 'admin' role."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please sign in to access MediStock.", "warning")
            return redirect(url_for("login", next=request.path))
        if session.get("user_role") != "admin":
            flash("Administrator privileges are required for that action.", "danger")
            return redirect(url_for("dashboard"))
        return view_func(*args, **kwargs)

    return wrapped


# ---------------------------------------------------------------------------
# DynamoDB & SNS Core Data Access Functions
# ---------------------------------------------------------------------------


def log_activity(
    action: str,
    details: str,
    performed_by: str,
    medicine_id: str = "-",
    medicine_name: str = "-",
    batch_number: str = "-",
) -> None:
    """Write an audit/activity record to the DynamoDB activity table."""
    try:
        _, _, activity_table = get_tables()
        now_iso = utc_now_iso()
        activity_table.put_item(
            Item={
                "log_type": "ACTIVITY",
                "timestamp_id": f"{now_iso}#{uuid.uuid4().hex[:8]}",
                "action": action,
                "medicine_id": medicine_id,
                "medicine_name": medicine_name,
                "batch_number": batch_number,
                "details": details,
                "performed_by": performed_by,
                "created_at": now_iso,
            }
        )
    except (ClientError, BotoCoreError) as exc:
        logger.warning("Failed to record activity log (%s): %s", action, exc)


def query_all_by_gsi(
    table,
    index_name: str,
    record_type_value: str,
    extra_key_condition=None,
) -> list[dict[str, Any]]:
    """Query all items from a DynamoDB GSI, transparently handling LastEvaluatedKey pagination."""
    items: list[dict[str, Any]] = []
    key_cond = Key("record_type").eq(record_type_value)
    if extra_key_condition is not None:
        key_cond = key_cond & extra_key_condition

    query_kwargs: dict[str, Any] = {
        "IndexName": index_name,
        "KeyConditionExpression": key_cond,
    }
    while True:
        response = table.query(**query_kwargs)
        items.extend(decimal_to_native(item) for item in response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        query_kwargs["ExclusiveStartKey"] = last_key
    return items


def fetch_medicine_with_batches(medicine_id: str) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Fetch a medicine's META record and all its BATCH items using a single partition query."""
    _, medicines_table, _ = get_tables()
    items: list[dict[str, Any]] = []
    query_kwargs: dict[str, Any] = {
        "KeyConditionExpression": Key("medicine_id").eq(medicine_id),
    }
    while True:
        resp = medicines_table.query(**query_kwargs)
        items.extend(decimal_to_native(item) for item in resp.get("Items", []))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        query_kwargs["ExclusiveStartKey"] = last_key

    meta: dict[str, Any] | None = None
    batches: list[dict[str, Any]] = []
    ref_date = today_utc_date()

    for item in items:
        if item.get("sk") == "META":
            meta = item
        elif str(item.get("sk", "")).startswith("BATCH#"):
            expiry_info = classify_batch_expiry(item.get("expiry_date", ""), ref_date)
            item["expiry_status"] = expiry_info["status"]
            item["expiry_label"] = expiry_info["label"]
            item["days_remaining"] = expiry_info["days_remaining"]
            batches.append(item)

    batches.sort(key=lambda b: (b.get("expiry_date", "9999-12-31"), b.get("batch_number", "")))
    return meta, batches


def compute_stock_breakdown(batches: list[dict[str, Any]]) -> dict[str, int]:
    """Calculate usable (non-expired), expired, expiring-soon, and total raw quantities."""
    usable_qty = 0
    expired_qty = 0
    expiring_soon_batches = 0
    expired_batches = 0
    ref_date = today_utc_date()

    for batch in batches:
        qty = int(batch.get("quantity", 0))
        info = classify_batch_expiry(batch.get("expiry_date", ""), ref_date)
        if info["status"] == "expired":
            expired_qty += qty
            expired_batches += 1
        else:
            usable_qty += qty
            if info["status"] == "expiring_soon":
                expiring_soon_batches += 1

    return {
        "usable_qty": usable_qty,
        "expired_qty": expired_qty,
        "total_raw_qty": usable_qty + expired_qty,
        "expiring_soon_batches": expiring_soon_batches,
        "expired_batches": expired_batches,
    }


def publish_low_stock_sns(
    medicine: dict[str, Any],
    usable_qty: int,
    status_label: str,
) -> tuple[bool, str]:
    """
    Publish an automated low-stock or out-of-stock alert to Amazon SNS.
    Strictly excludes any personal user or patient information.
    """
    if not SNS_TOPIC_ARN or "YOUR_ACCOUNT_ID" in SNS_TOPIC_ARN:
        msg = "SNS_TOPIC_ARN is not configured with a valid AWS Topic ARN."
        logger.warning("SNS alert skipped: %s", msg)
        return False, msg

    subject = f"[MediStock Alert] {status_label}: {medicine['name']} ({medicine['medicine_id']})"[:100]
    message_lines = [
        "MEDISTOCK AUTOMATED INVENTORY ALERT",
        "===================================",
        f"Alert Status      : {status_label}",
        f"Medicine ID       : {medicine['medicine_id']}",
        f"Medicine Name     : {medicine['name']}",
        f"Category          : {medicine.get('category', 'N/A')}",
        f"Manufacturer      : {medicine.get('manufacturer', 'N/A')}",
        f"Usable Quantity   : {usable_qty} units (excludes expired batches)",
        f"Minimum Threshold : {medicine.get('min_threshold', 0)} units",
        f"Timestamp (UTC)   : {utc_now_iso()}",
        "",
        "Action Required: Please review inventory in MediStock and initiate restocking.",
    ]
    message_body = "\n".join(message_lines)

    try:
        sns_client = get_sns_client()
        response = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message=message_body,
        )
        message_id = response.get("MessageId", "unknown")
        logger.info(
            "SNS alert published for %s (%s). MessageId=%s",
            medicine["medicine_id"],
            status_label,
            message_id,
        )
        return True, message_id
    except (ClientError, BotoCoreError) as exc:
        err_msg = format_aws_error(exc, "SNS alert publish")
        return False, err_msg


def sync_medicine_stock_and_alerts(
    medicine_id: str,
    performed_by: str,
) -> dict[str, Any]:
    """
    Recalculate a medicine's usable quantity from its non-expired batches,
    update DynamoDB META item atomically with optimistic locking, and trigger or
    reset the Amazon SNS notification state.
    """
    _, medicines_table, _ = get_tables()
    meta, batches = fetch_medicine_with_batches(medicine_id)
    if not meta:
        return {"ok": False, "sns_status": "none", "message": "Medicine not found."}

    breakdown = compute_stock_breakdown(batches)
    usable_qty = breakdown["usable_qty"]
    min_threshold = int(meta.get("min_threshold", 0))
    stock_status = classify_stock_status(usable_qty, min_threshold)
    is_below_threshold = usable_qty == 0 or usable_qty < min_threshold

    currently_notified = bool(meta.get("low_stock_notified", False))
    expected_version = int(meta.get("version", 1))
    now_iso = utc_now_iso()

    new_notified_flag = currently_notified
    last_alert_at = meta.get("last_alert_at", "")
    last_alert_status = meta.get("last_alert_status", "OK")
    sns_feedback: dict[str, Any] = {"sns_status": "unchanged", "message": ""}

    if is_below_threshold:
        alert_label = "OUT OF STOCK" if usable_qty == 0 else "LOW STOCK"
        last_alert_status = alert_label
        if not currently_notified:
            ok, info = publish_low_stock_sns(meta, usable_qty, alert_label)
            if ok:
                new_notified_flag = True
                last_alert_at = now_iso
                sns_feedback = {
                    "sns_status": "sent",
                    "message": f"SNS alert submitted (MessageId: {info}).",
                }
                log_activity(
                    action="SNS_ALERT_SENT",
                    details=f"{alert_label} alert submitted to SNS (MessageId: {info}). Usable stock: {usable_qty}, Threshold: {min_threshold}.",
                    performed_by=performed_by,
                    medicine_id=medicine_id,
                    medicine_name=meta.get("name", "-"),
                )
            else:
                sns_feedback = {"sns_status": "failed", "message": info}
                log_activity(
                    action="SNS_ALERT_FAILED",
                    details=f"Failed to send {alert_label} SNS alert: {info}",
                    performed_by=performed_by,
                    medicine_id=medicine_id,
                    medicine_name=meta.get("name", "-"),
                )
    else:
        # Stock is replenished at or above threshold: re-arm future alerts.
        if currently_notified:
            sns_feedback = {
                "sns_status": "rearmed",
                "message": "Stock replenished above threshold; SNS alert state reset for future drops.",
            }
        new_notified_flag = False
        last_alert_status = "OK"

    medicines_table.update_item(
        Key={"medicine_id": medicine_id, "sk": "META"},
        UpdateExpression=(
            "SET total_usable_quantity = :uq, expired_quantity = :eq, "
            "low_stock_notified = :lbn, last_alert_at = :laa, "
            "last_alert_status = :las, updated_at = :ua, version = :nv"
        ),
        ConditionExpression="version = :ev",
        ExpressionAttributeValues={
            ":uq": usable_qty,
            ":eq": breakdown["expired_qty"],
            ":lbn": new_notified_flag,
            ":laa": last_alert_at,
            ":las": last_alert_status,
            ":ua": now_iso,
            ":nv": expected_version + 1,
            ":ev": expected_version,
        },
    )

    return {
        "ok": True,
        "usable_qty": usable_qty,
        "stock_status": stock_status,
        **sns_feedback,
    }


def flash_sns_feedback(sync_result: dict[str, Any]) -> None:
    """Display a clear flash message describing SNS notification outcome."""
    sns_status = sync_result.get("sns_status")
    msg = sync_result.get("message", "")
    if sns_status == "sent":
        flash(f"Automated low-stock alert triggered: {msg}", "warning")
    elif sns_status == "failed":
        flash(
            f"Inventory saved in DynamoDB, but SNS email alert failed: {msg}",
            "danger",
        )
    elif sns_status == "rearmed":
        flash(msg, "info")


# ---------------------------------------------------------------------------
# Public & Authentication Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    """Render the public MediStock overview landing page."""
    return render_template("index.html")


@app.route("/health")
def health():
    """Lightweight health check endpoint for EC2 verification."""
    return jsonify(
        {
            "status": "ok",
            "service": "MediStock",
            "aws_region": AWS_REGION,
            "tables": {
                "users": USERS_TABLE_NAME,
                "medicines": MEDICINES_TABLE_NAME,
                "activity": ACTIVITY_TABLE_NAME,
            },
            "sns_configured": bool(SNS_TOPIC_ARN and "YOUR_ACCOUNT_ID" not in SNS_TOPIC_ARN),
        }
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new MediStock user in Amazon DynamoDB with hashed password."""
    if session.get("user_email"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        department = request.form.get("department", "").strip() or "Central Pharmacy"
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        errors: list[str] = []
        if len(full_name) < 2 or len(full_name) > 80:
            errors.append("Full name must be between 2 and 80 characters.")
        if not EMAIL_REGEX.match(email):
            errors.append("Please enter a valid email address.")
        if len(department) > 80:
            errors.append("Department name must be 80 characters or fewer.")
        if len(password) < 8:
            errors.append("Password must be at least 8 characters long.")
        if password != confirm_password:
            errors.append("Passwords do not match.")

        if errors:
            for err in errors:
                flash(err, "danger")
            return render_template(
                "register.html",
                form_data={"full_name": full_name, "email": email, "department": department},
            )

        try:
            users_table, _, _ = get_tables()
            # Bootstrap assumption: the very first user in an empty table becomes 'admin';
            # every subsequent public registration is assigned 'staff'.
            existing_probe = users_table.scan(Limit=1, ProjectionExpression="email")
            assigned_role = "admin" if existing_probe.get("Count", 0) == 0 else "staff"

            now_iso = utc_now_iso()
            users_table.put_item(
                Item={
                    "email": email,
                    "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
                    "full_name": full_name,
                    "department": department,
                    "password_hash": generate_password_hash(password),
                    "role": assigned_role,
                    "is_active": True,
                    "created_at": now_iso,
                    "last_login": "",
                },
                ConditionExpression="attribute_not_exists(email)",
            )
            log_activity(
                action="USER_REGISTER",
                details=f"Registered new {assigned_role} account ({department}).",
                performed_by=email,
            )
            if assigned_role == "admin":
                flash(
                    "Registration successful! Because this is the first MediStock account, you were assigned the Administrator role.",
                    "success",
                )
            else:
                flash(
                    "Registration successful! Your Inventory Staff account is ready. Please sign in.",
                    "success",
                )
            return redirect(url_for("login"))

        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                flash("An account with this email address already exists.", "danger")
            else:
                flash(format_aws_error(exc, "user registration"), "danger")
        except BotoCoreError as exc:
            flash(format_aws_error(exc, "user registration"), "danger")

        return render_template(
            "register.html",
            form_data={"full_name": full_name, "email": email, "department": department},
        )

    return render_template("register.html", form_data={})


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate a user against Amazon DynamoDB and establish a secure session."""
    if session.get("user_email"):
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Email and password are required.", "danger")
            return render_template("login.html", email=email)

        try:
            users_table, _, _ = get_tables()
            resp = users_table.get_item(Key={"email": email})
            user = resp.get("Item")

            if not user or not check_password_hash(user.get("password_hash", ""), password):
                flash("Invalid email or password.", "danger")
                return render_template("login.html", email=email)

            if not user.get("is_active", True):
                flash("Your account has been deactivated. Contact an administrator.", "danger")
                return render_template("login.html", email=email)

            now_iso = utc_now_iso()
            users_table.update_item(
                Key={"email": email},
                UpdateExpression="SET last_login = :ll",
                ExpressionAttributeValues={":ll": now_iso},
            )

            csrf_fresh = secrets.token_hex(32)
            session.clear()
            session["csrf_token"] = csrf_fresh
            session["user_email"] = user["email"]
            session["user_name"] = user.get("full_name", user["email"])
            session["user_role"] = user.get("role", "staff")
            session["user_department"] = user.get("department", "Pharmacy")
            session["last_activity"] = time.time()
            session.permanent = True

            log_activity(
                action="USER_LOGIN",
                details=f"User signed in ({session['user_role']}).",
                performed_by=user["email"],
            )
            flash(f"Welcome back, {session['user_name']}!", "success")

            next_url = request.args.get("next", "")
            if next_url.startswith("/") and not next_url.startswith("//"):
                return redirect(next_url)
            return redirect(url_for("dashboard"))

        except (ClientError, BotoCoreError) as exc:
            flash(format_aws_error(exc, "user sign-in"), "danger")
            return render_template("login.html", email=email)

    return render_template("login.html", email="")


@app.route("/logout", methods=["POST"])
def logout():
    """Clear the user session and redirect to the login page."""
    session.clear()
    session["csrf_token"] = secrets.token_hex(32)
    flash("You have been signed out securely.", "info")
    return redirect(url_for("login"))


# ---------------------------------------------------------------------------
# Dashboard & Inventory Views
# ---------------------------------------------------------------------------


@app.route("/dashboard")
@login_required
def dashboard():
    """Render the real-time inventory KPI dashboard sourced from DynamoDB."""
    try:
        _, medicines_table, activity_table = get_tables()
        medicines = query_all_by_gsi(medicines_table, "record_type-name-index", "MEDICINE")
        batches = query_all_by_gsi(medicines_table, "record_type-expiry-index", "BATCH")

        activity_resp = activity_table.query(
            KeyConditionExpression=Key("log_type").eq("ACTIVITY"),
            ScanIndexForward=False,
            Limit=10,
        )
        recent_activities = [decimal_to_native(item) for item in activity_resp.get("Items", [])]
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading dashboard data"), "danger")
        return render_template(
            "dashboard.html",
            stats={
                "total_medicines": 0,
                "total_usable_stock": 0,
                "low_stock_count": 0,
                "out_of_stock_count": 0,
                "expiring_soon_count": 0,
                "expired_batches_count": 0,
            },
            low_stock_medicines=[],
            expiry_alert_batches=[],
            recent_activities=[],
        )

    # Group batches by medicine_id so expired batches are never counted as usable stock
    batches_by_med: dict[str, list[dict[str, Any]]] = {}
    ref_date = today_utc_date()
    expiry_alert_batches: list[dict[str, Any]] = []
    med_lookup = {m["medicine_id"]: m for m in medicines}

    expiring_soon_count = 0
    expired_batches_count = 0

    for batch in batches:
        med_id = batch.get("medicine_id", "")
        batches_by_med.setdefault(med_id, []).append(batch)

        info = classify_batch_expiry(batch.get("expiry_date", ""), ref_date)
        if info["status"] in ("expired", "expiring_soon"):
            if info["status"] == "expired":
                expired_batches_count += 1
            else:
                expiring_soon_count += 1
            med_info = med_lookup.get(med_id, {})
            expiry_alert_batches.append(
                {
                    **batch,
                    "medicine_name": med_info.get("name", med_id),
                    "category": med_info.get("category", "-"),
                    "expiry_status": info["status"],
                    "expiry_label": info["label"],
                    "days_remaining": info["days_remaining"],
                }
            )

    expiry_alert_batches.sort(key=lambda b: b.get("expiry_date", "9999-12-31"))

    total_usable_stock = 0
    low_stock_medicines: list[dict[str, Any]] = []
    out_of_stock_count = 0
    low_stock_count = 0

    for med in medicines:
        med_batches = batches_by_med.get(med["medicine_id"], [])
        breakdown = compute_stock_breakdown(med_batches)
        usable = breakdown["usable_qty"]
        min_threshold = int(med.get("min_threshold", 0))
        status = classify_stock_status(usable, min_threshold)

        total_usable_stock += usable
        med_enriched = {
            **med,
            "usable_qty": usable,
            "expired_qty": breakdown["expired_qty"],
            "batch_count": len(med_batches),
            "stock_status": status["code"],
            "stock_label": status["label"],
        }
        if status["code"] == "out_of_stock":
            out_of_stock_count += 1
            low_stock_medicines.append(med_enriched)
        elif status["code"] == "low_stock":
            low_stock_count += 1
            low_stock_medicines.append(med_enriched)

    low_stock_medicines.sort(key=lambda m: (m["usable_qty"], m.get("name", "")))

    stats = {
        "total_medicines": len(medicines),
        "total_usable_stock": total_usable_stock,
        "low_stock_count": low_stock_count,
        "out_of_stock_count": out_of_stock_count,
        "expiring_soon_count": expiring_soon_count,
        "expired_batches_count": expired_batches_count,
    }

    return render_template(
        "dashboard.html",
        stats=stats,
        low_stock_medicines=low_stock_medicines[:8],
        expiry_alert_batches=expiry_alert_batches[:8],
        recent_activities=recent_activities,
    )


@app.route("/inventory")
@login_required
def inventory():
    """List, search, filter, and paginate medicines from Amazon DynamoDB."""
    search_query = request.args.get("q", "").strip()
    selected_category = request.args.get("category", "all").strip()
    selected_status = request.args.get("status", "all").strip()
    cursor = request.args.get("cursor", "").strip()
    try:
        page = max(1, int(request.args.get("page", "1")))
    except ValueError:
        page = 1

    has_filters = bool(
        search_query or selected_category != "all" or selected_status != "all"
    )

    try:
        _, medicines_table, _ = get_tables()
        all_batches = query_all_by_gsi(medicines_table, "record_type-expiry-index", "BATCH")
        batches_by_med: dict[str, list[dict[str, Any]]] = {}
        for batch in all_batches:
            batches_by_med.setdefault(batch.get("medicine_id", ""), []).append(batch)

        next_cursor = ""
        has_next = False
        has_prev = False

        if not has_filters:
            # Native DynamoDB ExclusiveStartKey / LastEvaluatedKey pagination on GSI
            query_kwargs: dict[str, Any] = {
                "IndexName": "record_type-name-index",
                "KeyConditionExpression": Key("record_type").eq("MEDICINE"),
                "Limit": PAGE_SIZE,
            }
            start_key = decode_cursor(cursor)
            if start_key:
                query_kwargs["ExclusiveStartKey"] = start_key
                has_prev = True
            resp = medicines_table.query(**query_kwargs)
            raw_medicines = [decimal_to_native(item) for item in resp.get("Items", [])]
            last_evaluated = resp.get("LastEvaluatedKey")
            if last_evaluated:
                next_cursor = encode_cursor(last_evaluated)
                has_next = True
        else:
            raw_medicines = query_all_by_gsi(
                medicines_table, "record_type-name-index", "MEDICINE"
            )

        enriched_medicines: list[dict[str, Any]] = []
        q_lower = search_query.lower()

        for med in raw_medicines:
            med_batches = batches_by_med.get(med["medicine_id"], [])
            breakdown = compute_stock_breakdown(med_batches)
            usable = breakdown["usable_qty"]
            status = classify_stock_status(usable, int(med.get("min_threshold", 0)))

            nearest_expiry = "-"
            valid_dates = sorted(
                b.get("expiry_date", "")
                for b in med_batches
                if int(b.get("quantity", 0)) > 0
            )
            if valid_dates:
                nearest_expiry = valid_dates[0]

            enriched = {
                **med,
                "usable_qty": usable,
                "expired_qty": breakdown["expired_qty"],
                "batch_count": len(med_batches),
                "expiring_soon_batches": breakdown["expiring_soon_batches"],
                "expired_batches": breakdown["expired_batches"],
                "nearest_expiry": nearest_expiry,
                "stock_status": status["code"],
                "stock_label": status["label"],
            }

            if has_filters:
                if q_lower:
                    haystack = " ".join(
                        [
                            str(med.get("medicine_id", "")),
                            str(med.get("name", "")),
                            str(med.get("manufacturer", "")),
                            str(med.get("category", "")),
                        ]
                    ).lower()
                    if q_lower not in haystack:
                        continue
                if selected_category != "all" and med.get("category") != selected_category:
                    continue
                if selected_status != "all" and status["code"] != selected_status:
                    continue

            enriched_medicines.append(enriched)

        total_matching = len(enriched_medicines)
        if has_filters:
            start_idx = (page - 1) * PAGE_SIZE
            end_idx = start_idx + PAGE_SIZE
            has_prev = page > 1
            has_next = end_idx < total_matching
            medicines_page = enriched_medicines[start_idx:end_idx]
        else:
            medicines_page = enriched_medicines

    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading medicine inventory"), "danger")
        medicines_page = []
        has_next = False
        has_prev = False
        next_cursor = ""
        total_matching = 0

    return render_template(
        "inventory.html",
        medicines=medicines_page,
        categories=MEDICINE_CATEGORIES,
        search_query=search_query,
        selected_category=selected_category,
        selected_status=selected_status,
        has_filters=has_filters,
        page=page,
        next_cursor=next_cursor,
        has_next=has_next,
        has_prev=has_prev,
        total_matching=total_matching,
    )


# ---------------------------------------------------------------------------
# Medicine & Batch CRUD Routes
# ---------------------------------------------------------------------------


@app.route("/medicines/add", methods=["GET", "POST"])
@login_required
def add_medicine():
    """Create a new medicine and its initial batch in DynamoDB."""
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        category = request.form.get("category", "").strip()
        manufacturer = request.form.get("manufacturer", "").strip()
        batch_number = request.form.get("batch_number", "").strip().upper()
        raw_qty = request.form.get("quantity", "").strip()
        raw_threshold = request.form.get("min_threshold", "").strip()
        raw_expiry = request.form.get("expiry_date", "").strip()
        raw_price = request.form.get("unit_price", "0.00").strip()

        errors: list[str] = []
        if len(name) < 2 or len(name) > 120:
            errors.append("Medicine name must be between 2 and 120 characters.")
        if category not in MEDICINE_CATEGORIES:
            errors.append("Please select a valid medicine category.")
        if len(manufacturer) < 2 or len(manufacturer) > 120:
            errors.append("Manufacturer must be between 2 and 120 characters.")
        if not BATCH_REGEX.match(batch_number):
            errors.append(
                "Batch number must be 2-40 characters (letters, numbers, '.', '-', '_')."
            )

        quantity = 0
        min_threshold = 0
        unit_price = Decimal("0.00")
        expiry_date = ""

        try:
            quantity = parse_positive_int(raw_qty, "Available quantity", allow_zero=True)
        except ValueError as err:
            errors.append(str(err))

        try:
            min_threshold = parse_positive_int(
                raw_threshold, "Minimum stock threshold", allow_zero=False
            )
        except ValueError as err:
            errors.append(str(err))

        try:
            unit_price = parse_unit_price(raw_price)
        except ValueError as err:
            errors.append(str(err))

        try:
            expiry_date = parse_expiry_date(raw_expiry)
        except ValueError as err:
            errors.append(str(err))

        if errors:
            for err in errors:
                flash(err, "danger")
            return render_template(
                "add_medicine.html",
                categories=MEDICINE_CATEGORIES,
                form_data=request.form,
            )

        medicine_id = f"MED-{uuid.uuid4().hex[:8].upper()}"
        now_iso = utc_now_iso()
        user_email = session["user_email"]

        try:
            _, medicines_table, _ = get_tables()
            medicines_table.put_item(
                Item={
                    "medicine_id": medicine_id,
                    "sk": "META",
                    "record_type": "MEDICINE",
                    "name": name,
                    "name_lower": name.lower(),
                    "category": category,
                    "manufacturer": manufacturer,
                    "min_threshold": min_threshold,
                    "unit_price": unit_price,
                    "total_usable_quantity": 0,
                    "expired_quantity": 0,
                    "low_stock_notified": False,
                    "last_alert_at": "",
                    "last_alert_status": "OK",
                    "version": 1,
                    "created_by": user_email,
                    "created_at": now_iso,
                    "updated_at": now_iso,
                },
                ConditionExpression="attribute_not_exists(medicine_id) AND attribute_not_exists(sk)",
            )

            medicines_table.put_item(
                Item={
                    "medicine_id": medicine_id,
                    "sk": f"BATCH#{batch_number}",
                    "record_type": "BATCH",
                    "batch_number": batch_number,
                    "quantity": quantity,
                    "expiry_date": expiry_date,
                    "unit_price": unit_price,
                    "version": 1,
                    "created_by": user_email,
                    "created_at": now_iso,
                    "updated_at": now_iso,
                },
                ConditionExpression="attribute_not_exists(sk)",
            )

            log_activity(
                action="ADD_MEDICINE",
                details=f"Created medicine with initial batch {batch_number} (Qty: {quantity}, Exp: {expiry_date}).",
                performed_by=user_email,
                medicine_id=medicine_id,
                medicine_name=name,
                batch_number=batch_number,
            )

            sync_res = sync_medicine_stock_and_alerts(medicine_id, user_email)
            flash(f"Medicine '{name}' ({medicine_id}) added successfully.", "success")
            flash_sns_feedback(sync_res)
            return redirect(url_for("medicine_details", medicine_id=medicine_id))

        except (ClientError, BotoCoreError) as exc:
            flash(format_aws_error(exc, "adding medicine"), "danger")
            return render_template(
                "add_medicine.html",
                categories=MEDICINE_CATEGORIES,
                form_data=request.form,
            )

    return render_template(
        "add_medicine.html",
        categories=MEDICINE_CATEGORIES,
        form_data={},
    )


@app.route("/medicines/<medicine_id>")
@login_required
def medicine_details(medicine_id: str):
    """Display full medicine profile, batch breakdown, expiry state, and stock controls."""
    try:
        meta, batches = fetch_medicine_with_batches(medicine_id)
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading medicine details"), "danger")
        return redirect(url_for("inventory"))

    if not meta:
        flash("Medicine record not found.", "warning")
        return redirect(url_for("inventory"))

    breakdown = compute_stock_breakdown(batches)
    stock_status = classify_stock_status(
        breakdown["usable_qty"], int(meta.get("min_threshold", 0))
    )
    can_delete_medicine = (
        session.get("user_role") == "admin"
        or meta.get("created_by") == session.get("user_email")
    )

    return render_template(
        "medicine_details.html",
        medicine=meta,
        batches=batches,
        breakdown=breakdown,
        stock_status=stock_status,
        can_delete_medicine=can_delete_medicine,
    )


@app.route("/medicines/<medicine_id>/edit", methods=["GET", "POST"])
@login_required
def edit_medicine(medicine_id: str):
    """Update medicine metadata using DynamoDB conditional write (optimistic locking)."""
    try:
        meta, _ = fetch_medicine_with_batches(medicine_id)
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading medicine for edit"), "danger")
        return redirect(url_for("inventory"))

    if not meta:
        flash("Medicine record not found.", "warning")
        return redirect(url_for("inventory"))

    if request.method == "POST":
        name = request.form.get("name", "").strip()
        category = request.form.get("category", "").strip()
        manufacturer = request.form.get("manufacturer", "").strip()
        raw_threshold = request.form.get("min_threshold", "").strip()
        raw_price = request.form.get("unit_price", "0.00").strip()
        raw_version = request.form.get("version", "1").strip()

        errors: list[str] = []
        if len(name) < 2 or len(name) > 120:
            errors.append("Medicine name must be between 2 and 120 characters.")
        if category not in MEDICINE_CATEGORIES:
            errors.append("Please select a valid medicine category.")
        if len(manufacturer) < 2 or len(manufacturer) > 120:
            errors.append("Manufacturer must be between 2 and 120 characters.")

        min_threshold = 0
        unit_price = Decimal("0.00")
        expected_version = int(meta.get("version", 1))
        try:
            min_threshold = parse_positive_int(
                raw_threshold, "Minimum stock threshold", allow_zero=False
            )
        except ValueError as err:
            errors.append(str(err))
        try:
            unit_price = parse_unit_price(raw_price)
        except ValueError as err:
            errors.append(str(err))
        try:
            expected_version = int(raw_version)
        except ValueError:
            errors.append("Invalid version token.")

        if errors:
            for err in errors:
                flash(err, "danger")
            return render_template(
                "edit_medicine.html",
                medicine={**meta, **request.form},
                categories=MEDICINE_CATEGORIES,
            )

        try:
            _, medicines_table, _ = get_tables()
            now_iso = utc_now_iso()
            medicines_table.update_item(
                Key={"medicine_id": medicine_id, "sk": "META"},
                UpdateExpression=(
                    "SET #n = :n, name_lower = :nl, category = :c, manufacturer = :m, "
                    "min_threshold = :mt, unit_price = :up, updated_at = :ua, version = :nv"
                ),
                ConditionExpression="version = :ev",
                ExpressionAttributeNames={"#n": "name"},
                ExpressionAttributeValues={
                    ":n": name,
                    ":nl": name.lower(),
                    ":c": category,
                    ":m": manufacturer,
                    ":mt": min_threshold,
                    ":up": unit_price,
                    ":ua": now_iso,
                    ":nv": expected_version + 1,
                    ":ev": expected_version,
                },
            )
            log_activity(
                action="EDIT_MEDICINE",
                details=f"Updated medicine details (Threshold: {min_threshold}, Price: {unit_price}).",
                performed_by=session["user_email"],
                medicine_id=medicine_id,
                medicine_name=name,
            )
            sync_res = sync_medicine_stock_and_alerts(medicine_id, session["user_email"])
            flash("Medicine details updated successfully.", "success")
            flash_sns_feedback(sync_res)
            return redirect(url_for("medicine_details", medicine_id=medicine_id))

        except (ClientError, BotoCoreError) as exc:
            flash(format_aws_error(exc, "updating medicine"), "danger")

    return render_template(
        "edit_medicine.html",
        medicine=meta,
        categories=MEDICINE_CATEGORIES,
    )


@app.route("/medicines/<medicine_id>/batches/add", methods=["POST"])
@login_required
def add_batch(medicine_id: str):
    """Add a new batch to an existing medicine record."""
    batch_number = request.form.get("batch_number", "").strip().upper()
    raw_qty = request.form.get("quantity", "").strip()
    raw_expiry = request.form.get("expiry_date", "").strip()
    raw_price = request.form.get("unit_price", "").strip()

    errors: list[str] = []
    if not BATCH_REGEX.match(batch_number):
        errors.append(
            "Batch number must be 2-40 characters (letters, numbers, '.', '-', '_')."
        )
    quantity = 0
    expiry_date = ""
    unit_price = Decimal("0.00")

    try:
        quantity = parse_positive_int(raw_qty, "Batch quantity", allow_zero=True)
    except ValueError as err:
        errors.append(str(err))
    try:
        expiry_date = parse_expiry_date(raw_expiry)
    except ValueError as err:
        errors.append(str(err))
    try:
        unit_price = parse_unit_price(raw_price or "0.00")
    except ValueError as err:
        errors.append(str(err))

    if errors:
        for err in errors:
            flash(err, "danger")
        return redirect(url_for("medicine_details", medicine_id=medicine_id))

    try:
        meta, _ = fetch_medicine_with_batches(medicine_id)
        if not meta:
            flash("Medicine record not found.", "warning")
            return redirect(url_for("inventory"))

        if not raw_price:
            unit_price = Decimal(str(meta.get("unit_price", "0.00")))

        _, medicines_table, _ = get_tables()
        now_iso = utc_now_iso()
        medicines_table.put_item(
            Item={
                "medicine_id": medicine_id,
                "sk": f"BATCH#{batch_number}",
                "record_type": "BATCH",
                "batch_number": batch_number,
                "quantity": quantity,
                "expiry_date": expiry_date,
                "unit_price": unit_price,
                "version": 1,
                "created_by": session["user_email"],
                "created_at": now_iso,
                "updated_at": now_iso,
            },
            ConditionExpression="attribute_not_exists(sk)",
        )
        log_activity(
            action="ADD_BATCH",
            details=f"Added batch {batch_number} (Qty: {quantity}, Exp: {expiry_date}).",
            performed_by=session["user_email"],
            medicine_id=medicine_id,
            medicine_name=meta.get("name", "-"),
            batch_number=batch_number,
        )
        sync_res = sync_medicine_stock_and_alerts(medicine_id, session["user_email"])
        flash(f"Batch '{batch_number}' added successfully.", "success")
        flash_sns_feedback(sync_res)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            flash(f"Batch '{batch_number}' already exists for this medicine.", "danger")
        else:
            flash(format_aws_error(exc, "adding batch"), "danger")
    except BotoCoreError as exc:
        flash(format_aws_error(exc, "adding batch"), "danger")

    return redirect(url_for("medicine_details", medicine_id=medicine_id))


@app.route("/medicines/<medicine_id>/batches/<path:batch_number>/adjust", methods=["POST"])
@login_required
def adjust_batch_stock(medicine_id: str, batch_number: str):
    """Update a batch's quantity and/or expiry date using conditional optimistic locking."""
    decoded_batch = unquote(batch_number).strip()
    raw_qty = request.form.get("quantity", "").strip()
    raw_expiry = request.form.get("expiry_date", "").strip()
    raw_version = request.form.get("version", "1").strip()

    try:
        new_qty = parse_positive_int(raw_qty, "Batch quantity", allow_zero=True)
        new_expiry = parse_expiry_date(raw_expiry)
        expected_version = int(raw_version)
    except ValueError as err:
        flash(str(err), "danger")
        return redirect(url_for("medicine_details", medicine_id=medicine_id))

    try:
        meta, _ = fetch_medicine_with_batches(medicine_id)
        if not meta:
            flash("Medicine record not found.", "warning")
            return redirect(url_for("inventory"))

        _, medicines_table, _ = get_tables()
        now_iso = utc_now_iso()
        medicines_table.update_item(
            Key={"medicine_id": medicine_id, "sk": f"BATCH#{decoded_batch}"},
            UpdateExpression=(
                "SET quantity = :q, expiry_date = :exp, updated_at = :ua, version = :nv"
            ),
            ConditionExpression="attribute_exists(sk) AND version = :ev",
            ExpressionAttributeValues={
                ":q": new_qty,
                ":exp": new_expiry,
                ":ua": now_iso,
                ":nv": expected_version + 1,
                ":ev": expected_version,
            },
        )
        log_activity(
            action="UPDATE_STOCK",
            details=f"Updated batch {decoded_batch} quantity to {new_qty} (Exp: {new_expiry}).",
            performed_by=session["user_email"],
            medicine_id=medicine_id,
            medicine_name=meta.get("name", "-"),
            batch_number=decoded_batch,
        )
        sync_res = sync_medicine_stock_and_alerts(medicine_id, session["user_email"])
        flash(f"Batch '{decoded_batch}' updated to {new_qty} units.", "success")
        flash_sns_feedback(sync_res)

    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "updating batch stock"), "danger")

    return redirect(url_for("medicine_details", medicine_id=medicine_id))


@app.route("/medicines/<medicine_id>/batches/<path:batch_number>/delete", methods=["POST"])
@login_required
def delete_batch(medicine_id: str, batch_number: str):
    """Delete a specific batch after verifying record ownership or administrator role."""
    decoded_batch = unquote(batch_number).strip()
    next_target = request.form.get("next", "")

    try:
        meta, batches = fetch_medicine_with_batches(medicine_id)
        if not meta:
            flash("Medicine record not found.", "warning")
            return redirect(url_for("inventory"))

        target_batch = next(
            (b for b in batches if b.get("batch_number") == decoded_batch), None
        )
        if not target_batch:
            flash("Batch not found.", "warning")
            return redirect(url_for("medicine_details", medicine_id=medicine_id))

        user_email = session.get("user_email")
        is_owner = (
            target_batch.get("created_by") == user_email
            or meta.get("created_by") == user_email
        )
        if session.get("user_role") != "admin" and not is_owner:
            flash(
                "Authorization denied: only administrators or the record creator can delete this batch.",
                "danger",
            )
            return redirect(url_for("medicine_details", medicine_id=medicine_id))

        _, medicines_table, _ = get_tables()
        medicines_table.delete_item(
            Key={"medicine_id": medicine_id, "sk": f"BATCH#{decoded_batch}"},
            ConditionExpression="attribute_exists(sk)",
        )
        log_activity(
            action="DELETE_BATCH",
            details=f"Removed batch {decoded_batch} (Qty was {target_batch.get('quantity', 0)}, Exp: {target_batch.get('expiry_date', '-')}).",
            performed_by=user_email or "unknown",
            medicine_id=medicine_id,
            medicine_name=meta.get("name", "-"),
            batch_number=decoded_batch,
        )
        sync_res = sync_medicine_stock_and_alerts(medicine_id, user_email or "system")
        flash(f"Batch '{decoded_batch}' removed.", "success")
        flash_sns_feedback(sync_res)
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "deleting batch"), "danger")

    if next_target == "expiry":
        return redirect(url_for("expiry_monitoring"))
    return redirect(url_for("medicine_details", medicine_id=medicine_id))


@app.route("/medicines/<medicine_id>/delete", methods=["POST"])
@login_required
def delete_medicine(medicine_id: str):
    """Delete a medicine and all its batches after verifying ownership or admin role."""
    try:
        meta, batches = fetch_medicine_with_batches(medicine_id)
        if not meta:
            flash("Medicine record not found.", "warning")
            return redirect(url_for("inventory"))

        user_email = session.get("user_email")
        if session.get("user_role") != "admin" and meta.get("created_by") != user_email:
            flash(
                "Authorization denied: only administrators or the medicine creator can delete this record.",
                "danger",
            )
            return redirect(url_for("medicine_details", medicine_id=medicine_id))

        _, medicines_table, _ = get_tables()
        with medicines_table.batch_writer() as writer:
            for batch in batches:
                writer.delete_item(
                    Key={"medicine_id": medicine_id, "sk": batch["sk"]}
                )
            writer.delete_item(Key={"medicine_id": medicine_id, "sk": "META"})

        log_activity(
            action="DELETE_MEDICINE",
            details=f"Deleted medicine and {len(batches)} associated batch(es).",
            performed_by=user_email or "unknown",
            medicine_id=medicine_id,
            medicine_name=meta.get("name", "-"),
        )
        flash(f"Medicine '{meta.get('name', medicine_id)}' deleted.", "success")
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "deleting medicine"), "danger")
        return redirect(url_for("medicine_details", medicine_id=medicine_id))

    return redirect(url_for("inventory"))


# ---------------------------------------------------------------------------
# Stock Monitoring, SNS Alerts & Expiry Monitoring Routes
# ---------------------------------------------------------------------------


@app.route("/low-stock")
@login_required
def low_stock():
    """Display medicines whose usable stock is below threshold or out of stock."""
    alerts: list[dict[str, Any]] = []
    try:
        _, medicines_table, _ = get_tables()
        medicines = query_all_by_gsi(medicines_table, "record_type-name-index", "MEDICINE")
        batches = query_all_by_gsi(medicines_table, "record_type-expiry-index", "BATCH")

        batches_by_med: dict[str, list[dict[str, Any]]] = {}
        for batch in batches:
            batches_by_med.setdefault(batch.get("medicine_id", ""), []).append(batch)

        for med in medicines:
            med_batches = batches_by_med.get(med["medicine_id"], [])
            breakdown = compute_stock_breakdown(med_batches)
            usable = breakdown["usable_qty"]
            threshold = int(med.get("min_threshold", 0))
            status = classify_stock_status(usable, threshold)
            if status["code"] in ("out_of_stock", "low_stock"):
                alerts.append(
                    {
                        **med,
                        "usable_qty": usable,
                        "expired_qty": breakdown["expired_qty"],
                        "shortage": max(0, threshold - usable),
                        "stock_status": status["code"],
                        "stock_label": status["label"],
                    }
                )
        alerts.sort(key=lambda item: (item["usable_qty"], item.get("name", "")))
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading low-stock alerts"), "danger")

    out_of_stock_total = sum(1 for item in alerts if item["stock_status"] == "out_of_stock")
    low_stock_total = sum(1 for item in alerts if item["stock_status"] == "low_stock")

    return render_template(
        "low_stock.html",
        alerts=alerts,
        out_of_stock_total=out_of_stock_total,
        low_stock_total=low_stock_total,
        sns_configured=bool(SNS_TOPIC_ARN and "YOUR_ACCOUNT_ID" not in SNS_TOPIC_ARN),
    )


@app.route("/low-stock/notify/<medicine_id>", methods=["POST"])
@admin_required
def notify_low_stock_manual(medicine_id: str):
    """Allow an administrator to manually send/resend an SNS alert for a low-stock medicine."""
    try:
        meta, batches = fetch_medicine_with_batches(medicine_id)
        if not meta:
            flash("Medicine record not found.", "warning")
            return redirect(url_for("low_stock"))

        breakdown = compute_stock_breakdown(batches)
        usable_qty = breakdown["usable_qty"]
        min_threshold = int(meta.get("min_threshold", 0))

        if usable_qty > 0 and usable_qty >= min_threshold:
            flash("This medicine is currently adequately stocked; no alert needed.", "info")
            return redirect(url_for("low_stock"))

        label = "OUT OF STOCK" if usable_qty == 0 else "LOW STOCK"
        ok, info = publish_low_stock_sns(meta, usable_qty, label)
        if ok:
            _, medicines_table, _ = get_tables()
            now_iso = utc_now_iso()
            expected_version = int(meta.get("version", 1))
            medicines_table.update_item(
                Key={"medicine_id": medicine_id, "sk": "META"},
                UpdateExpression=(
                    "SET low_stock_notified = :lbn, last_alert_at = :laa, "
                    "last_alert_status = :las, updated_at = :ua, version = :nv"
                ),
                ConditionExpression="version = :ev",
                ExpressionAttributeValues={
                    ":lbn": True,
                    ":laa": now_iso,
                    ":las": label,
                    ":ua": now_iso,
                    ":nv": expected_version + 1,
                    ":ev": expected_version,
                },
            )
            log_activity(
                action="SNS_ALERT_SENT",
                details=f"Manual {label} SNS alert submitted by admin (MessageId: {info}).",
                performed_by=session["user_email"],
                medicine_id=medicine_id,
                medicine_name=meta.get("name", "-"),
            )
            flash(f"SNS notification submitted for '{meta['name']}' (MessageId: {info}).", "success")
        else:
            log_activity(
                action="SNS_ALERT_FAILED",
                details=f"Manual SNS alert failed: {info}",
                performed_by=session["user_email"],
                medicine_id=medicine_id,
                medicine_name=meta.get("name", "-"),
            )
            flash(f"Failed to send SNS alert: {info}", "danger")
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "sending SNS alert"), "danger")

    return redirect(url_for("low_stock"))


@app.route("/expiry-monitoring")
@login_required
def expiry_monitoring():
    """Display batch-wise expiry monitoring with clear expired vs expiring-soon separation."""
    selected_filter = request.args.get("filter", "alerts").strip()
    if selected_filter not in ("alerts", "expired", "expiring_soon", "all"):
        selected_filter = "alerts"

    batches_view: list[dict[str, Any]] = []
    counts = {"expired": 0, "expiring_soon": 0, "valid": 0}

    try:
        _, medicines_table, _ = get_tables()
        medicines = query_all_by_gsi(medicines_table, "record_type-name-index", "MEDICINE")
        med_lookup = {m["medicine_id"]: m for m in medicines}

        raw_batches = query_all_by_gsi(
            medicines_table, "record_type-expiry-index", "BATCH"
        )
        ref_date = today_utc_date()

        for batch in raw_batches:
            info = classify_batch_expiry(batch.get("expiry_date", ""), ref_date)
            counts[info["status"]] = counts.get(info["status"], 0) + 1

            if selected_filter == "alerts" and info["status"] not in ("expired", "expiring_soon"):
                continue
            if selected_filter == "expired" and info["status"] != "expired":
                continue
            if selected_filter == "expiring_soon" and info["status"] != "expiring_soon":
                continue

            med = med_lookup.get(batch.get("medicine_id", ""), {})
            user_email = session.get("user_email")
            can_dispose = (
                session.get("user_role") == "admin"
                or batch.get("created_by") == user_email
                or med.get("created_by") == user_email
            )

            batches_view.append(
                {
                    **batch,
                    "medicine_name": med.get("name", batch.get("medicine_id")),
                    "category": med.get("category", "-"),
                    "expiry_status": info["status"],
                    "expiry_label": info["label"],
                    "days_remaining": info["days_remaining"],
                    "can_dispose": can_dispose,
                }
            )
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading expiry monitoring data"), "danger")

    return render_template(
        "expiry_monitoring.html",
        batches=batches_view,
        selected_filter=selected_filter,
        counts=counts,
    )


# ---------------------------------------------------------------------------
# User Management (Administrator Only)
# ---------------------------------------------------------------------------


@app.route("/users")
@admin_required
def users():
    """List all registered users for role and status management."""
    user_list: list[dict[str, Any]] = []
    try:
        users_table, _, _ = get_tables()
        scan_kwargs: dict[str, Any] = {}
        while True:
            resp = users_table.scan(**scan_kwargs)
            for item in resp.get("Items", []):
                clean = decimal_to_native(item)
                clean.pop("password_hash", None)
                user_list.append(clean)
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
        user_list.sort(key=lambda u: (u.get("role", "staff") != "admin", u.get("email", "")))
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "loading users"), "danger")

    return render_template("users.html", users=user_list)


@app.route("/users/<path:target_email>/role", methods=["POST"])
@admin_required
def update_user_role(target_email: str):
    """Toggle a user's role between 'admin' and 'staff', guarding against zero-admin lockout."""
    email = unquote(target_email).strip().lower()
    new_role = request.form.get("role", "").strip()
    if new_role not in ("admin", "staff"):
        flash("Invalid role specified.", "danger")
        return redirect(url_for("users"))

    try:
        users_table, _, _ = get_tables()
        resp = users_table.get_item(Key={"email": email})
        target_user = resp.get("Item")
        if not target_user:
            flash("User not found.", "warning")
            return redirect(url_for("users"))

        if target_user.get("role") == "admin" and new_role == "staff":
            all_users = users_table.scan(ProjectionExpression="email, #r, is_active", ExpressionAttributeNames={"#r": "role"}).get("Items", [])
            active_admins = [
                u for u in all_users if u.get("role") == "admin" and u.get("is_active", True)
            ]
            if len(active_admins) <= 1 and any(u["email"] == email for u in active_admins):
                flash("Cannot demote the last active administrator.", "danger")
                return redirect(url_for("users"))

        users_table.update_item(
            Key={"email": email},
            UpdateExpression="SET #r = :r",
            ExpressionAttributeNames={"#r": "role"},
            ExpressionAttributeValues={":r": new_role},
        )
        if email == session.get("user_email"):
            session["user_role"] = new_role

        log_activity(
            action="ROLE_CHANGED",
            details=f"Changed role of {email} to {new_role}.",
            performed_by=session["user_email"],
        )
        flash(f"Updated role for {email} to {new_role.title()}.", "success")
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "updating user role"), "danger")

    return redirect(url_for("users"))


@app.route("/users/<path:target_email>/status", methods=["POST"])
@admin_required
def toggle_user_status(target_email: str):
    """Activate or deactivate a user account, preventing self-deactivation."""
    email = unquote(target_email).strip().lower()
    if email == session.get("user_email"):
        flash("You cannot deactivate your own currently signed-in account.", "danger")
        return redirect(url_for("users"))

    try:
        users_table, _, _ = get_tables()
        resp = users_table.get_item(Key={"email": email})
        target_user = resp.get("Item")
        if not target_user:
            flash("User not found.", "warning")
            return redirect(url_for("users"))

        new_state = not bool(target_user.get("is_active", True))
        users_table.update_item(
            Key={"email": email},
            UpdateExpression="SET is_active = :s",
            ExpressionAttributeValues={":s": new_state},
        )
        state_label = "activated" if new_state else "deactivated"
        log_activity(
            action="USER_STATUS_CHANGED",
            details=f"Account {email} {state_label}.",
            performed_by=session["user_email"],
        )
        flash(f"Account {email} has been {state_label}.", "success")
    except (ClientError, BotoCoreError) as exc:
        flash(format_aws_error(exc, "updating user status"), "danger")

    return redirect(url_for("users"))


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------


@app.errorhandler(403)
def handle_403(error):
    """Render a clean 403 error message without leaking internal traces."""
    flash(getattr(error, "description", "Access denied."), "danger")
    if session.get("user_email"):
        return render_template("index.html"), 403
    return render_template("login.html", email=""), 403


@app.errorhandler(404)
def handle_404(_error):
    """Render a clean 404 response with safe navigation."""
    flash("The requested page could not be found.", "warning")
    return render_template("index.html"), 404


@app.errorhandler(500)
def handle_500(error):
    """Log unexpected server errors and show a safe error response."""
    logger.exception("Unhandled application error: %s", error)
    flash("An unexpected server error occurred. Please check application logs.", "danger")
    return render_template("index.html"), 500


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "5000")),
        debug=os.environ.get("FLASK_ENV", "production") == "development",
    )
