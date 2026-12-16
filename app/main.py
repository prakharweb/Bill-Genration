
import os
import io
import csv
import base64
import sqlite3
import psycopg2
from psycopg2.extras import RealDictCursor
import hashlib
import os
import io
import csv
import base64
import sqlite3
import psycopg2
from psycopg2.extras import RealDictCursor
import hashlib
import secrets
import re

from datetime import date, datetime
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Request, Form, Depends, HTTPException, UploadFile, File
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware


# =========================================================
# CONFIGURATION
# =========================================================

APP_SECRET = os.getenv(
    "APP_SECRET",
    "local-development-secret-change-before-deployment"
)

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_PATH = os.getenv("DB_PATH", "./invoices.db")
USE_POSTGRES = bool(DATABASE_URL)

app = FastAPI(title="Recruitment Invoice Manager")

INDIAN_STATES = ['Andhra Pradesh', 'Arunachal Pradesh', 'Assam', 'Bihar', 'Chhattisgarh', 'Goa', 'Gujarat', 'Haryana', 'Himachal Pradesh', 'Jharkhand', 'Karnataka', 'Kerala', 'Madhya Pradesh', 'Maharashtra', 'Manipur', 'Meghalaya', 'Mizoram', 'Nagaland', 'Odisha', 'Punjab', 'Rajasthan', 'Sikkim', 'Tamil Nadu', 'Telangana', 'Tripura', 'Uttar Pradesh', 'Uttarakhand', 'West Bengal', 'Andaman and Nicobar Islands', 'Chandigarh', 'Dadra and Nagar Haveli and Daman and Diu', 'Delhi', 'Jammu and Kashmir', 'Ladakh', 'Lakshadweep', 'Puducherry']


app.add_middleware(
    SessionMiddleware,
    secret_key=APP_SECRET,
    https_only=os.getenv("HTTPS_ONLY", "false").lower() == "true",
    same_site="lax"
)

app.mount(
    "/static",
    StaticFiles(directory="app/static"),
    name="static"
)

templates = Jinja2Templates(directory="app/templates")

# Seller logo and QR images are stored as data URIs in the database.
# This keeps them available across Render restarts and redeploys, provided
# DATABASE_URL points to persistent PostgreSQL (for example Neon).
UPLOAD_DIR = os.path.join("app", "static", "uploads")
os.makedirs(UPLOAD_DIR, exist_ok=True)
MAX_QR_BYTES = 3 * 1024 * 1024  # 3 MB per image


# =========================================================
# DATABASE
# =========================================================


class CompatCursor:
    """Small compatibility wrapper so the existing SQLite-style app can use PostgreSQL."""
    def __init__(self, cursor, lastrowid=None):
        self._cursor = cursor
        self.lastrowid = lastrowid

    def fetchone(self):
        row = self._cursor.fetchone()
        return dict(row) if row is not None and not isinstance(row, dict) else row

    def fetchall(self):
        rows = self._cursor.fetchall()
        return [dict(row) if not isinstance(row, dict) else row for row in rows]

    def __iter__(self):
        for row in self._cursor:
            yield dict(row) if not isinstance(row, dict) else row

    def rowcount(self):
        return self._cursor.rowcount

    @property
    def description(self):
        return self._cursor.description


class CompatConnection:
    def __init__(self, raw):
        self.raw = raw

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                self.raw.commit()
            else:
                self.raw.rollback()
        finally:
            self.raw.close()
        return False

    def commit(self):
        self.raw.commit()

    def rollback(self):
        self.raw.rollback()

    def close(self):
        self.raw.close()

    def execute(self, sql, params=()):
        # SQLite schema-inspection command translated to PostgreSQL metadata.
        pragma = re.match(r"\s*PRAGMA\s+table_info\((\w+)\)\s*;?\s*$", sql, re.I)
        if USE_POSTGRES and pragma:
            table = pragma.group(1)
            cur = self.raw.cursor(cursor_factory=RealDictCursor)
            cur.execute(
                """SELECT ordinal_position - 1 AS cid, column_name AS name,
                          data_type AS type, 0 AS notnull, column_default AS dflt_value,
                          CASE WHEN is_identity='YES' OR column_default LIKE 'nextval%%'
                               THEN 1 ELSE 0 END AS pk
                   FROM information_schema.columns
                   WHERE table_schema = current_schema() AND table_name = %s
                   ORDER BY ordinal_position""",
                (table,)
            )
            return CompatCursor(cur)

        if USE_POSTGRES:
            query = sql.replace("?", "%s")
            # Add RETURNING id for invoice inserts because the original code reads lastrowid.
            invoice_insert = bool(re.match(r"\s*INSERT\s+INTO\s+invoices\s*\(", query, re.I))
            if invoice_insert and "RETURNING" not in query.upper():
                query = query.rstrip().rstrip(";") + " RETURNING id"
            cur = self.raw.cursor(cursor_factory=RealDictCursor)
            cur.execute(query, params or ())
            lastrowid = None
            if invoice_insert:
                returned = cur.fetchone()
                if returned:
                    lastrowid = returned.get("id")
            return CompatCursor(cur, lastrowid)

        cur = self.raw.execute(sql, params or ())
        return CompatCursor(cur, getattr(cur, "lastrowid", None))

    def executescript(self, script):
        if not USE_POSTGRES:
            return self.raw.executescript(script)
        cur = self.raw.cursor(cursor_factory=RealDictCursor)
        # The schema script contains simple CREATE TABLE statements only.
        statements = [part.strip() for part in script.split(";") if part.strip()]
        for statement in statements:
            statement = re.sub(
                r"\bINTEGER\s+PRIMARY\s+KEY\b",
                "SERIAL PRIMARY KEY",
                statement,
                flags=re.I
            )
            statement = statement.replace("REAL", "DOUBLE PRECISION")
            cur.execute(statement)
        return CompatCursor(cur)


def connect():
    if USE_POSTGRES:
        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL is missing")
        url = DATABASE_URL
        # Neon requires SSL; append it if the connection URL has no sslmode.
        if "sslmode=" not in url:
            url += ("&" if "?" in url else "?") + "sslmode=require"
        raw = psycopg2.connect(url, connect_timeout=15)
        return CompatConnection(raw)

    db_directory = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(db_directory, exist_ok=True)
    raw = sqlite3.connect(DB_PATH, timeout=30)
    raw.row_factory = sqlite3.Row
    raw.execute("PRAGMA foreign_keys = ON")
    return CompatConnection(raw)


def hashpw(password):
    # Retained for compatibility with the existing starter project.
    # Replace with Argon2/bcrypt before production deployment.
    return hashlib.sha256(password.encode("utf-8")).hexdigest()


def init_db():
    with connect() as c:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                active INTEGER NOT NULL DEFAULT 1,
                env_managed_admin INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS sellers (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                address TEXT,
                bank_account TEXT,
                bank_name TEXT,
                ifsc TEXT,
                pan TEXT,
                msme TEXT,
                email TEXT,
                phone TEXT,
                state TEXT DEFAULT 'Uttar Pradesh',
                gstin TEXT,
                qr_code TEXT,
                active INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS invoices (
                id INTEGER PRIMARY KEY,
                invoice_no TEXT UNIQUE NOT NULL,
                invoice_date TEXT,
                created_by INTEGER,
                seller_id INTEGER,
                client_name TEXT,
                client_address TEXT,
                candidate_name TEXT,
                designation TEXT,
                doj TEXT,
                salary REAL,
                description TEXT,
                amount REAL,
                status TEXT DEFAULT 'Draft',
                remark TEXT DEFAULT '',
                payment_status TEXT NOT NULL DEFAULT 'Due',
                invoice_type TEXT NOT NULL DEFAULT 'Non-GST',
                client_gstin TEXT,
                client_state TEXT,
                place_of_supply TEXT,
                gst_rate REAL DEFAULT 18,
                cgst_amount REAL DEFAULT 0,
                sgst_amount REAL DEFAULT 0,
                igst_amount REAL DEFAULT 0,
                total_amount REAL DEFAULT 0,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(created_by) REFERENCES users(id),
                FOREIGN KEY(seller_id) REFERENCES sellers(id)
            );

            CREATE TABLE IF NOT EXISTS audit (
                id INTEGER PRIMARY KEY,
                invoice_id INTEGER,
                user_id INTEGER,
                action TEXT,
                at TEXT DEFAULT CURRENT_TIMESTAMP
            );
        """)

        # Migration for existing databases
        columns = {
            row["name"]
            for row in c.execute("PRAGMA table_info(users)").fetchall()
        }

        if "full_name" not in columns:
            c.execute("ALTER TABLE users ADD COLUMN full_name TEXT")
        if "env_managed_admin" not in columns:
            c.execute("ALTER TABLE users ADD COLUMN env_managed_admin INTEGER NOT NULL DEFAULT 0")

        seller_columns = {
            row["name"] for row in c.execute("PRAGMA table_info(sellers)").fetchall()
        }
        if "qr_code" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN qr_code TEXT")
        if "company_logo" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN company_logo TEXT")
        if "state" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN state TEXT DEFAULT 'Uttar Pradesh'")
        if "gstin" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN gstin TEXT")

        invoice_columns = {
            row["name"] for row in c.execute("PRAGMA table_info(invoices)").fetchall()
        }
        if "remark" not in invoice_columns:
            c.execute("ALTER TABLE invoices ADD COLUMN remark TEXT DEFAULT ''")
        if "payment_status" not in invoice_columns:
            c.execute("ALTER TABLE invoices ADD COLUMN payment_status TEXT NOT NULL DEFAULT 'Due'")
        collaboration_columns = {
            "remark_admin": "TEXT DEFAULT ''",
            "remark_user": "TEXT DEFAULT ''",
            "payment_status_admin": "TEXT",
            "payment_status_user": "TEXT NOT NULL DEFAULT 'Due'",
            "remark_admin_by": "INTEGER",
            "remark_user_by": "INTEGER",
        }
        for column_name, column_type in collaboration_columns.items():
            if column_name not in invoice_columns:
                c.execute(f"ALTER TABLE invoices ADD COLUMN {column_name} {column_type}")

        # Keep existing admin-entered values visible after upgrading.
        c.execute("""
            UPDATE invoices
            SET remark_admin = COALESCE(NULLIF(remark_admin, ''), remark, ''),
                payment_status_admin = COALESCE(NULLIF(payment_status_admin, ''), payment_status, 'Due')
        """)
        invoice_gst_columns = {
            "invoice_type": "TEXT NOT NULL DEFAULT 'Non-GST'",
            "client_gstin": "TEXT",
            "client_state": "TEXT",
            "place_of_supply": "TEXT",
            "gst_rate": "REAL DEFAULT 18",
            "cgst_amount": "REAL DEFAULT 0",
            "sgst_amount": "REAL DEFAULT 0",
            "igst_amount": "REAL DEFAULT 0",
            "total_amount": "REAL DEFAULT 0"
        }
        for column_name, column_type in invoice_gst_columns.items():
            if column_name not in invoice_columns:
                c.execute(f"ALTER TABLE invoices ADD COLUMN {column_name} {column_type}")
        c.execute("UPDATE invoices SET total_amount = amount WHERE total_amount IS NULL OR total_amount = 0")

        # Existing users initially use their username as full name.
        c.execute("""
            UPDATE users
            SET full_name = username
            WHERE full_name IS NULL OR TRIM(full_name) = ''
        """)

        # Synchronize the primary admin from Render ENV on every startup.
        # Only the ENV-managed admin is changed; other user/admin accounts stay untouched.
        admin_username_env = os.getenv("ADMIN_USERNAME", "").strip()
        admin_password_env = os.getenv("ADMIN_PASSWORD", "")

        if admin_username_env and admin_password_env:
            if len(admin_password_env) < 8:
                raise RuntimeError("ADMIN_PASSWORD must be at least 8 characters")

            managed_admin = c.execute(
                "SELECT id FROM users WHERE env_managed_admin = 1 ORDER BY id LIMIT 1"
            ).fetchone()

            if managed_admin:
                target_admin_id = managed_admin["id"]
            else:
                # First ENV sync adopts the oldest existing admin account.
                first_admin = c.execute(
                    "SELECT id FROM users WHERE role = 'admin' ORDER BY id LIMIT 1"
                ).fetchone()
                target_admin_id = first_admin["id"] if first_admin else None

            username_owner = c.execute(
                "SELECT id FROM users WHERE username = ?",
                (admin_username_env,)
            ).fetchone()

            if username_owner and target_admin_id is not None and username_owner["id"] != target_admin_id:
                raise RuntimeError(
                    "ADMIN_USERNAME is already used by another account. "
                    "Set a unique ADMIN_USERNAME in Render."
                )

            if target_admin_id is None:
                c.execute("""
                    INSERT INTO users
                        (username, full_name, password_hash, role, active, env_managed_admin)
                    VALUES (?, ?, ?, 'admin', 1, 1)
                """, (
                    admin_username_env,
                    admin_username_env,
                    hashpw(admin_password_env)
                ))
            else:
                c.execute("""
                    UPDATE users
                    SET username = ?, full_name = ?, password_hash = ?,
                        role = 'admin', active = 1, env_managed_admin = 1
                    WHERE id = ?
                """, (
                    admin_username_env,
                    admin_username_env,
                    hashpw(admin_password_env),
                    target_admin_id
                ))

        elif not c.execute("SELECT id FROM users LIMIT 1").fetchone():
            # Bootstrap only when no users exist and ENV credentials are not configured.
            bootstrap_username = "admin"
            bootstrap_password = "ChangeMe123!"
            c.execute("""
                INSERT INTO users
                    (username, full_name, password_hash, role, active)
                VALUES (?, ?, ?, 'admin', 1)
            """, (
                bootstrap_username,
                bootstrap_username,
                hashpw(bootstrap_password)
            ))

        c.commit()


@app.on_event("startup")
def startup():
    init_db()
    migrate_legacy_seller_images()


# =========================================================
# AUTHENTICATION
# =========================================================

def current_user(request: Request):
    user_id = request.session.get("uid")

    if not user_id:
        return None

    with connect() as c:
        return c.execute("""
            SELECT * FROM users
            WHERE id = ? AND active = 1
        """, (user_id,)).fetchone()


def require_user(request: Request):
    user = current_user(request)

    if not user:
        raise HTTPException(
            status_code=401,
            detail="Please log in"
        )

    return user


def admin_only(user):
    if user["role"] != "admin":
        raise HTTPException(
            status_code=403,
            detail="Admin access required"
        )


# =========================================================
# AUTOMATIC INVOICE / VOUCHER NUMBER
# Format: D.S-20261021-12:00
# =========================================================

def generate_invoice_number(full_name, conn):
    now = datetime.now(ZoneInfo("Asia/Kolkata"))

    # Divyanshu Srivastava -> D.S
    words = re.findall(
        r"[A-Za-z0-9]+",
        (full_name or "").strip()
    )

    initials = ".".join(
        word[0].upper() for word in words
    )

    if not initials:
        initials = "U"

    # Example: D.S-20261021-12:00
    base = f"{initials}-{now.strftime('%Y%m%d-%H:%M')}"

    invoice_no = base
    counter = 2

    # Avoid duplicate invoice numbers within the same minute.
    while conn.execute(
        "SELECT 1 FROM invoices WHERE invoice_no = ?",
        (invoice_no,)
    ).fetchone():

        invoice_no = f"{base}-{counter:02d}"
        counter += 1

    return invoice_no


# =========================================================
# DASHBOARD
# =========================================================

@app.get("/", response_class=HTMLResponse)
def home(request: Request):
    user = current_user(request)

    if not user:
        return RedirectResponse("/login", status_code=302)

    with connect() as c:
        if user["role"] == "admin":

            invoices = c.execute("""
                SELECT
                    i.*,
                    s.name AS seller_name,
                    u.username,
                    u.full_name,
                    admin_editor.full_name AS remark_admin_by_name,
                    user_editor.full_name AS remark_user_by_name
                FROM invoices i
                LEFT JOIN sellers s ON s.id = i.seller_id
                LEFT JOIN users u ON u.id = i.created_by
                LEFT JOIN users admin_editor ON admin_editor.id = i.remark_admin_by
                LEFT JOIN users user_editor ON user_editor.id = i.remark_user_by
                ORDER BY i.id DESC
            """).fetchall()

            sellers = c.execute("""
                SELECT * FROM sellers
                ORDER BY name
            """).fetchall()

            users = c.execute("""
                SELECT id, username, full_name, role, active
                FROM users
                ORDER BY id
            """).fetchall()

        else:

            invoices = c.execute("""
                SELECT
                    i.*,
                    s.name AS seller_name,
                    u.username,
                    u.full_name,
                    admin_editor.full_name AS remark_admin_by_name,
                    user_editor.full_name AS remark_user_by_name
                FROM invoices i
                LEFT JOIN sellers s ON s.id = i.seller_id
                LEFT JOIN users u ON u.id = i.created_by
                LEFT JOIN users admin_editor ON admin_editor.id = i.remark_admin_by
                LEFT JOIN users user_editor ON user_editor.id = i.remark_user_by
                WHERE i.created_by = ?
                ORDER BY i.id DESC
            """, (user["id"],)).fetchall()

            sellers = c.execute("""
                SELECT * FROM sellers
                WHERE active = 1
                ORDER BY name
            """).fetchall()

            users = []

    return templates.TemplateResponse(request, "index.html", {
            "user": user,
            "invoices": invoices,
            "sellers": sellers,
            "users": users,
            "today": date.today().isoformat(),
            "indian_states": INDIAN_STATES
        
        })


# =========================================================
# LOGIN / LOGOUT
# =========================================================

@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    return templates.TemplateResponse(request, "login.html", {
            "error": ""
        
        })


@app.post("/login")
def login(
    request: Request,
    username: str = Form(...),
    password: str = Form(...)
):
    with connect() as c:
        user = c.execute("""
            SELECT * FROM users
            WHERE username = ? AND active = 1
        """, (username.strip(),)).fetchone()

    if not user or user["password_hash"] != hashpw(password):
        return templates.TemplateResponse(request, "login.html", {
            "error": "Invalid username or password"
            
        }, status_code=401)

    request.session.clear()
    request.session["uid"] = user["id"]

    return RedirectResponse("/", status_code=303)


@app.post("/logout")
def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login", status_code=303)


# =========================================================
# ADMIN: CREATE USER
# =========================================================

@app.post("/users")
def create_user(
    request: Request,
    full_name: str = Form(...),
    username: str = Form(...),
    password: str = Form(...),
    role: str = Form("user"),
    user=Depends(require_user)
):
    admin_only(user)

    full_name = full_name.strip()
    username = username.strip()

    if not full_name or not username:
        raise HTTPException(
            status_code=400,
            detail="Full name and username are required"
        )

    if len(password) < 8:
        raise HTTPException(
            status_code=400,
            detail="Password must be at least 8 characters"
        )

    if role not in ("user", "admin"):
        role = "user"

    try:
        with connect() as c:
            c.execute("""
                INSERT INTO users
                    (full_name, username, password_hash, role)
                VALUES (?, ?, ?, ?)
            """, (
                full_name,
                username,
                hashpw(password),
                role
            ))
            c.commit()

    except (sqlite3.IntegrityError, psycopg2.IntegrityError):
        raise HTTPException(
            status_code=400,
            detail="Username already exists"
        )

    return RedirectResponse("/", status_code=303)


# =========================================================
# ADMIN: CREATE SELLER PROFILE
# =========================================================

def save_qr_upload(qr_file: UploadFile | None) -> str | None:
    """Validate an uploaded logo/QR image and store it in the DB as a data URI.

    The existing DB columns are TEXT, so this works with both SQLite and
    PostgreSQL without adding a separate media service or schema migration.
    """
    if not qr_file or not qr_file.filename:
        return None

    allowed_mime = {
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".webp": "image/webp",
    }
    ext = os.path.splitext(qr_file.filename.lower())[1]
    if ext not in allowed_mime:
        raise HTTPException(400, "Image must be PNG, JPG, JPEG, or WEBP")

    content = qr_file.file.read(MAX_QR_BYTES + 1)
    if len(content) > MAX_QR_BYTES:
        raise HTTPException(400, "Image must be 3 MB or smaller")
    if not content:
        return None

    signatures = {
        ".png": content.startswith(b"\x89PNG\r\n\x1a\n"),
        ".jpg": content.startswith(b"\xff\xd8\xff"),
        ".jpeg": content.startswith(b"\xff\xd8\xff"),
        ".webp": len(content) >= 12 and content[:4] == b"RIFF" and content[8:12] == b"WEBP",
    }
    if not signatures.get(ext, False):
        raise HTTPException(400, "Uploaded file does not appear to be a valid image")

    encoded = base64.b64encode(content).decode("ascii")
    return f"data:{allowed_mime[ext]};base64,{encoded}"


def migrate_legacy_seller_images():
    """Convert old /static/uploads paths to DB data URIs when files still exist."""
    with connect() as c:
        sellers = c.execute(
            "SELECT id, qr_code, company_logo FROM sellers"
        ).fetchall()
        for seller in sellers:
            updates = {}
            for column in ("qr_code", "company_logo"):
                value = seller.get(column)
                if not value or not value.startswith("/static/uploads/"):
                    continue
                filename = os.path.basename(value)
                old_path = os.path.join(UPLOAD_DIR, filename)
                if not os.path.isfile(old_path):
                    # The file was already removed by an ephemeral deployment.
                    # User can re-upload it once; future deployments will retain it.
                    continue
                try:
                    with open(old_path, "rb") as image_file:
                        content = image_file.read(MAX_QR_BYTES + 1)
                    if not content or len(content) > MAX_QR_BYTES:
                        continue
                    ext = os.path.splitext(filename.lower())[1]
                    mime = {".png": "image/png", ".jpg": "image/jpeg",
                            ".jpeg": "image/jpeg", ".webp": "image/webp"}.get(ext)
                    if not mime:
                        continue
                    updates[column] = f"data:{mime};base64," + base64.b64encode(content).decode("ascii")
                except OSError:
                    continue
            if updates:
                assignments = ", ".join(f"{column} = ?" for column in updates)
                params = list(updates.values()) + [seller["id"]]
                c.execute(f"UPDATE sellers SET {assignments} WHERE id = ?", params)
        c.commit()


@app.post("/users/{user_id}/edit")
def edit_user(
    user_id: int,
    full_name: str = Form(...),
    username: str = Form(...),
    role: str = Form("user"),
    active: str = Form("1"),
    new_password: str = Form(""),
    user=Depends(require_user),
):
    """Admin can edit account details and set a new password; existing passwords are never exposed."""
    admin_only(user)
    full_name = full_name.strip()
    username = username.strip()
    if not full_name or not username:
        raise HTTPException(status_code=400, detail="Full name and username are required")
    if role not in ("user", "admin"):
        raise HTTPException(status_code=400, detail="Invalid role")
    is_active = 1 if active == "1" else 0
    if new_password and len(new_password) < 8:
        raise HTTPException(status_code=400, detail="New password must be at least 8 characters")

    with connect() as c:
        target = c.execute("SELECT id, role, active FROM users WHERE id = ?", (user_id,)).fetchone()
        if not target:
            raise HTTPException(status_code=404, detail="User not found")

        # Do not allow an admin to lock themselves out or remove the last active admin.
        if user_id == int(user["id"]):
            role = "admin"
            is_active = 1
        if target["role"] == "admin" and target["active"] and (role != "admin" or not is_active):
            admins = c.execute("SELECT COUNT(*) AS n FROM users WHERE role = 'admin' AND active = 1").fetchone()
            if admins and admins["n"] <= 1:
                raise HTTPException(status_code=400, detail="Cannot deactivate or demote the last active admin")

        try:
            if new_password:
                c.execute("UPDATE users SET full_name = ?, username = ?, role = ?, active = ?, password_hash = ? WHERE id = ?",
                          (full_name, username, role, is_active, hashpw(new_password), user_id))
            else:
                c.execute("UPDATE users SET full_name = ?, username = ?, role = ?, active = ? WHERE id = ?",
                          (full_name, username, role, is_active, user_id))
            c.commit()
        except (sqlite3.IntegrityError, psycopg2.IntegrityError):
            raise HTTPException(status_code=400, detail="Username already exists")
    return RedirectResponse("/#user-management", status_code=303)


@app.post("/account/change-password")
def change_own_password(
    current_password: str = Form(...),
    new_password: str = Form(...),
    confirm_password: str = Form(...),
    user=Depends(require_user),
):
    """Allow a signed-in user to change their own password after verifying the current one."""
    if len(new_password) < 8:
        raise HTTPException(status_code=400, detail="New password must be at least 8 characters")
    if new_password != confirm_password:
        raise HTTPException(status_code=400, detail="New password and confirmation do not match")
    if new_password == current_password:
        raise HTTPException(status_code=400, detail="New password must be different from the current password")

    with connect() as c:
        record = c.execute("SELECT password_hash FROM users WHERE id = ?", (int(user["id"]),)).fetchone()
        if not record or record["password_hash"] != hashpw(current_password):
            raise HTTPException(status_code=400, detail="Current password is incorrect")
        c.execute("UPDATE users SET password_hash = ? WHERE id = ?", (hashpw(new_password), int(user["id"])))
        c.commit()

    return RedirectResponse("/?password_changed=1", status_code=303)


@app.post("/users/{user_id}/delete")
def delete_user(user_id: int, user=Depends(require_user)):
    """Admin-only user deletion. Protect current/last admin and invoice history."""
    admin_only(user)
    if int(user["id"]) == user_id:
        raise HTTPException(status_code=400, detail="You cannot delete your own account while signed in")

    with connect() as c:
        target = c.execute("SELECT id, username, role FROM users WHERE id = ?", (user_id,)).fetchone()
        if not target:
            raise HTTPException(status_code=404, detail="User not found")

        if target["role"] == "admin":
            admins = c.execute("SELECT COUNT(*) AS n FROM users WHERE role = 'admin' AND active = 1").fetchone()
            if admins and admins["n"] <= 1:
                raise HTTPException(status_code=400, detail="Cannot delete the last active admin")

        linked = c.execute("SELECT COUNT(*) AS n FROM invoices WHERE created_by = ?", (user_id,)).fetchone()
        if linked and linked["n"] > 0:
            raise HTTPException(
                status_code=409,
                detail="This user has invoices. Delete or reassign those invoices first; historical invoice records are protected."
            )

        c.execute("DELETE FROM users WHERE id = ?", (user_id,))
        c.commit()

    return RedirectResponse("/", status_code=303)


@app.post("/sellers")
def create_seller(
    request: Request,
    name: str = Form(...),
    address: str = Form(""),
    bank_account: str = Form(""),
    bank_name: str = Form(""),
    ifsc: str = Form(""),
    pan: str = Form(""),
    msme: str = Form(""),
    email: str = Form(""),
    phone: str = Form(""),
    state: str = Form("Uttar Pradesh"),
    gstin: str = Form(""),
    qr_file: UploadFile | None = File(None),
    logo_file: UploadFile | None = File(None),
    user=Depends(require_user)
):
    admin_only(user)
    if state not in INDIAN_STATES:
        raise HTTPException(400, "Select a valid seller state")
    gstin = gstin.strip().upper()
    if gstin and not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", gstin):
        raise HTTPException(400, "Supplier GSTIN format is invalid")
    qr_code = save_qr_upload(qr_file)
    company_logo = save_qr_upload(logo_file)
    with connect() as c:
        c.execute("""
            INSERT INTO sellers
                (name, address, bank_account, bank_name, ifsc, pan, msme, email, phone, state, gstin, qr_code, company_logo)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            name.strip(), address, bank_account, bank_name, ifsc,
            pan, msme, email, phone, state, gstin.strip().upper(), qr_code, company_logo
        ))
        c.commit()
    return RedirectResponse("/", status_code=303)


@app.post("/sellers/{seller_id}/edit")
def edit_seller(
    seller_id: int,
    request: Request,
    name: str = Form(...),
    address: str = Form(""),
    bank_account: str = Form(""),
    bank_name: str = Form(""),
    ifsc: str = Form(""),
    pan: str = Form(""),
    msme: str = Form(""),
    email: str = Form(""),
    phone: str = Form(""),
    state: str = Form("Uttar Pradesh"),
    gstin: str = Form(""),
    qr_file: UploadFile | None = File(None),
    logo_file: UploadFile | None = File(None),
    user=Depends(require_user)
):
    admin_only(user)
    if state not in INDIAN_STATES:
        raise HTTPException(400, "Select a valid seller state")
    gstin = gstin.strip().upper()
    if gstin and not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", gstin):
        raise HTTPException(400, "Supplier GSTIN format is invalid")
    with connect() as c:
        existing = c.execute("SELECT * FROM sellers WHERE id = ?", (seller_id,)).fetchone()
        if not existing:
            raise HTTPException(404, "Seller profile not found")
        qr_code = save_qr_upload(qr_file) or existing["qr_code"]
        company_logo = save_qr_upload(logo_file) or existing["company_logo"]
        c.execute("""
            UPDATE sellers SET name=?, address=?, bank_account=?, bank_name=?,
                ifsc=?, pan=?, msme=?, email=?, phone=?, state=?, gstin=?, qr_code=?, company_logo=?
            WHERE id=?
        """, (name.strip(), address, bank_account, bank_name, ifsc, pan,
              msme, email, phone, state, gstin.strip().upper(), qr_code, company_logo, seller_id))
        c.commit()
    return RedirectResponse("/#seller-profiles", status_code=303)


@app.post("/sellers/{seller_id}/delete")
def delete_seller(
    seller_id: int,
    request: Request,
    user=Depends(require_user)
):
    admin_only(user)
    with connect() as c:
        seller = c.execute("SELECT id FROM sellers WHERE id = ?", (seller_id,)).fetchone()
        if not seller:
            raise HTTPException(404, "Seller profile not found")
        used = c.execute("SELECT 1 FROM invoices WHERE seller_id = ? LIMIT 1", (seller_id,)).fetchone()
        if used:
            # Keep historical invoice references intact; hide this seller from new invoices.
            c.execute("UPDATE sellers SET active = 0 WHERE id = ?", (seller_id,))
        else:
            c.execute("DELETE FROM sellers WHERE id = ?", (seller_id,))
        c.commit()
    return RedirectResponse("/#seller-profiles", status_code=303)


# =========================================================
# CREATE INVOICE
# =========================================================

@app.post("/invoices")
def create_invoice(
    request: Request,
    invoice_no: str = Form(""),
    invoice_date: str = Form(...),
    seller_id: int = Form(...),
    client_name: str = Form(...),
    client_address: str = Form(""),
    candidate_name: str = Form(...),
    designation: str = Form(""),
    doj: str = Form(""),
    salary: float = Form(0),
    description: str = Form("Recruitment / Manpower Supply"),
    amount: float = Form(...),
    invoice_type: str = Form("Non-GST"),
    client_gstin: str = Form(""),
    client_state: str = Form(""),
    gst_rate: float = Form(18),
    user=Depends(require_user)
):
    if salary < 0 or amount < 0:
        raise HTTPException(400, "Salary and amount cannot be negative")
    if invoice_type not in ("GST", "Non-GST"):
        raise HTTPException(400, "Invalid invoice type")

    cgst_amount = sgst_amount = igst_amount = 0.0
    place_of_supply = client_state.strip() if client_state else ""
    total_amount = round(amount, 2)

    with connect() as c:
        seller = c.execute("SELECT * FROM sellers WHERE id = ? AND active = 1", (seller_id,)).fetchone()
        if not seller:
            raise HTTPException(400, "Select a valid seller")

        if invoice_type == "GST":
            if not seller["gstin"]:
                raise HTTPException(400, "Add Seller GSTIN in Seller Profile before creating a GST invoice")
            if not seller["state"] or client_state not in INDIAN_STATES:
                raise HTTPException(400, "Select valid Supplier and Hospital states")
            if round(float(gst_rate), 2) != 18.0:
                raise HTTPException(400, "This invoice setup is configured for 18% GST")
            if client_gstin and not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", client_gstin.strip().upper()):
                raise HTTPException(400, "Hospital GSTIN format is invalid")
            place_of_supply = client_state
            tax = round(amount * float(gst_rate) / 100, 2)
            if seller["state"].strip().lower() == client_state.strip().lower():
                cgst_amount = round(tax / 2, 2)
                sgst_amount = round(tax - cgst_amount, 2)
            else:
                igst_amount = tax
            total_amount = round(amount + cgst_amount + sgst_amount + igst_amount, 2)

        if not invoice_no.strip():
            invoice_no = generate_invoice_number(user["full_name"] or user["username"], c)
        else:
            invoice_no = invoice_no.strip()

        try:
            cursor = c.execute("""
                INSERT INTO invoices (
                    invoice_no, invoice_date, created_by, seller_id, client_name,
                    client_address, candidate_name, designation, doj, salary,
                    description, amount, invoice_type, client_gstin, client_state,
                    place_of_supply, gst_rate, cgst_amount, sgst_amount, igst_amount, total_amount
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                invoice_no, invoice_date, user["id"], seller_id, client_name,
                client_address, candidate_name, designation, doj, salary,
                description, amount, invoice_type, client_gstin.strip().upper(),
                client_state, place_of_supply, float(gst_rate), cgst_amount,
                sgst_amount, igst_amount, total_amount
            ))
            invoice_id = cursor.lastrowid
            c.execute("INSERT INTO audit (invoice_id, user_id, action) VALUES (?, ?, ?)",
                      (invoice_id, user["id"], "created"))
            c.commit()
        except (sqlite3.IntegrityError, psycopg2.IntegrityError):
            raise HTTPException(400, "Invoice number already exists")

    return RedirectResponse("/", status_code=303)


# =========================================================
# EDIT INVOICE
# =========================================================

@app.post("/invoices/{iid}/edit")
def edit_invoice(
    iid: int,
    request: Request,
    invoice_date: str = Form(...),
    seller_id: int = Form(...),
    client_name: str = Form(...),
    client_address: str = Form(""),
    candidate_name: str = Form(...),
    designation: str = Form(""),
    doj: str = Form(""),
    salary: float = Form(0),
    description: str = Form(""),
    amount: float = Form(...),
    status: str = Form("Draft"),
    user=Depends(require_user)
):
    if salary < 0 or amount < 0:
        raise HTTPException(
            status_code=400,
            detail="Salary and amount cannot be negative"
        )

    if status not in ("Draft", "Issued", "Cancelled"):
        status = "Draft"

    with connect() as c:
        invoice = c.execute("""
            SELECT * FROM invoices WHERE id = ?
        """, (iid,)).fetchone()

        if not invoice:
            raise HTTPException(404, "Invoice not found")

        if (
            user["role"] != "admin"
            and invoice["created_by"] != user["id"]
        ):
            raise HTTPException(403, "Not allowed")

        seller = c.execute("""
            SELECT id FROM sellers
            WHERE id = ? AND active = 1
        """, (seller_id,)).fetchone()

        if not seller:
            raise HTTPException(400, "Invalid seller")

        c.execute("""
            UPDATE invoices
            SET invoice_date = ?,
                seller_id = ?,
                client_name = ?,
                client_address = ?,
                candidate_name = ?,
                designation = ?,
                doj = ?,
                salary = ?,
                description = ?,
                amount = ?,
                status = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
        """, (
            invoice_date,
            seller_id,
            client_name,
            client_address,
            candidate_name,
            designation,
            doj,
            salary,
            description,
            amount,
            status,
            iid
        ))

        c.execute("""
            INSERT INTO audit
                (invoice_id, user_id, action)
            VALUES (?, ?, ?)
        """, (iid, user["id"], "edited"))

        c.commit()

    return RedirectResponse("/", status_code=303)


# =========================================================
# VIEW / PRINT INVOICE
# =========================================================

@app.post("/invoices/{iid}/payment-details")
def update_invoice_payment_details(
    iid: int,
    remark: str = Form(""),
    payment_status: str = Form("Due"),
    user=Depends(require_user),
):
    """Admins and invoice owners can independently update their own remark/payment status."""
    allowed_statuses = {"Due", "Not Due", "Received"}
    if payment_status not in allowed_statuses:
        raise HTTPException(status_code=400, detail="Invalid payment status")

    remark = remark.strip()[:2000]
    with connect() as c:
        invoice = c.execute(
            "SELECT id, created_by FROM invoices WHERE id = ?", (iid,)
        ).fetchone()
        if not invoice:
            raise HTTPException(status_code=404, detail="Invoice not found")

        if user["role"] == "admin":
            c.execute("""
                UPDATE invoices
                SET remark_admin = ?, payment_status_admin = ?,
                    remark_admin_by = ?, remark = ?, payment_status = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (remark, payment_status, user["id"], remark, payment_status, iid))
        else:
            if invoice["created_by"] != user["id"]:
                raise HTTPException(status_code=403, detail="You can update only your own invoices")
            c.execute("""
                UPDATE invoices
                SET remark_user = ?, payment_status_user = ?,
                    remark_user_by = ?, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (remark, payment_status, user["id"], iid))
        c.commit()
    return RedirectResponse("/#invoices", status_code=303)


@app.post("/invoices/{iid}/delete")
def delete_invoice(iid: int, user=Depends(require_user)):
    """Allow admins to permanently delete an invoice and its audit entries."""
    admin_only(user)
    with connect() as c:
        invoice = c.execute("SELECT id FROM invoices WHERE id = ?", (iid,)).fetchone()
        if not invoice:
            raise HTTPException(status_code=404, detail="Invoice not found")
        # Audit rows are not foreign-key cascaded in the existing schema.
        c.execute("DELETE FROM audit WHERE invoice_id = ?", (iid,))
        c.execute("DELETE FROM invoices WHERE id = ?", (iid,))
        c.commit()
    return RedirectResponse("/", status_code=303)


@app.get("/invoice/{iid}", response_class=HTMLResponse)
def invoice_view(
    iid: int,
    request: Request,
    user=Depends(require_user)
):
    with connect() as c:
        invoice = c.execute("""
            SELECT
                i.*,
                s.name AS seller_name,
                s.address AS seller_address,
                s.bank_account,
                s.bank_name,
                s.ifsc,
                s.pan,
                s.msme,
                s.email,
                s.phone,
                s.state AS seller_state,
                s.gstin AS seller_gstin,
                s.qr_code,
                s.company_logo,
                u.username,
                u.full_name
            FROM invoices i
            JOIN sellers s ON s.id = i.seller_id
            JOIN users u ON u.id = i.created_by
            WHERE i.id = ?
        """, (iid,)).fetchone()

    if not invoice:
        raise HTTPException(404, "Invoice not found")

    if (
        user["role"] != "admin"
        and invoice["created_by"] != user["id"]
    ):
        raise HTTPException(403, "Not allowed")

    return templates.TemplateResponse(request, "invoice.html", {
            "user": user,
            "i": invoice
        
        })


# =========================================================
# CSV EXPORT
# Admin: all invoices
# User: own invoices only
# =========================================================

@app.get("/export.csv")
def export_csv(user=Depends(require_user)):
    with connect() as c:
        query = """
            SELECT
                i.invoice_no,
                i.invoice_date,
                u.username AS created_by,
                u.full_name AS created_by_name,
                s.name AS seller_name,
                s.address AS seller_address,
                s.bank_account,
                s.bank_name,
                s.ifsc,
                s.pan,
                s.msme,
                i.client_name,
                i.client_address,
                i.candidate_name,
                i.designation,
                i.doj,
                i.salary,
                i.description,
                i.amount,
                i.status,
                i.remark,
                i.payment_status,
                i.updated_at
            FROM invoices i
            LEFT JOIN users u ON u.id = i.created_by
            LEFT JOIN sellers s ON s.id = i.seller_id
        """

        if user["role"] != "admin":
            query += " WHERE i.created_by = ?"
            rows = c.execute(
                query + " ORDER BY i.id DESC",
                (user["id"],)
            ).fetchall()
        else:
            rows = c.execute(
                query + " ORDER BY i.id DESC"
            ).fetchall()

    stream = io.StringIO()
    writer = csv.writer(stream)

    if rows:
        writer.writerow(rows[0].keys())
        for row in rows:
            writer.writerow([row[key] for key in row.keys()])
    else:
        writer.writerow([
            "invoice_no",
            "invoice_date",
            "created_by",
            "seller_name",
            "client_name",
            "candidate_name",
            "doj",
            "salary",
            "amount",
            "status",
            "remark",
            "payment_status"
        ])

    content = "\ufeff" + stream.getvalue()

    return StreamingResponse(
        iter([content]),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition":
                "attachment; filename=recruitment_invoices.csv"
        }
    )

import secrets
import re

from datetime import date, datetime
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Request, Form, Depends, HTTPException, UploadFile, File
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware


# =========================================================
# CONFIGURATION
# =========================================================

APP_SECRET = os.getenv(
    "APP_SECRET",
    "local-development-secret-change-before-deployment"
)

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_PATH = os.getenv("DB_PATH", "./invoices.db")
USE_POSTGRES = bool(DATABASE_URL)

app = FastAPI(title="Recruitment Invoice Manager")

INDIAN_STATES = ['Andhra Pradesh', 'Arunachal Pradesh', 'Assam', 'Bihar', 'Chhattisgarh', 'Goa', 'Gujarat', 'Haryana', 'Himachal Pradesh', 'Jharkhand', 'Karnataka', 'Kerala', 'Madhya Pradesh', 'Maharashtra', 'Manipur', 'Meghalaya', 'Mizoram', 'Nagaland', 'Odisha', 'Punjab', 'Rajasthan', 'Sikkim', 'Tamil Nadu', 'Telangana', 'Tripura', 'Uttar Pradesh', 'Uttarakhand', 'West Bengal', 'Andaman and Nicobar Islands', 'Chandigarh', 'Dadra and Nagar Haveli and Daman and Diu', 'Delhi', 'Jammu and Kashmir', 'Ladakh', 'Lakshadweep', 'Puducherry']


app.add_middleware(
    SessionMiddleware,
    secret_key=APP_SECRET,
    https_only=os.getenv("HTTPS_ONLY", "false").lower() == "true",
    same_site="lax"
)

app.mount(
    "/static",
    StaticFiles(directory="app/static"),
    name="static"
)

templates = Jinja2Templates(directory="app/templates")

# Seller logo and QR images are stored as data URIs in the database.
# This keeps them available across Render restarts and redeploys, provided
# DATABASE_URL points to persistent PostgreSQL (for example Neon).
UPLOAD_DIR = os.path.join("app", "static", "uploads")
os.makedirs(UPLOAD_DIR, exist_ok=True)
MAX_QR_BYTES = 3 * 1024 * 1024  # 3 MB per image


# =========================================================
# DATABASE
# =========================================================


class CompatCursor:
    """Small compatibility wrapper so the existing SQLite-style app can use PostgreSQL."""
    def __init__(self, cursor, lastrowid=None):
        self._cursor = cursor
        self.lastrowid = lastrowid

    def fetchone(self):
        row = self._cursor.fetchone()
        return dict(row) if row is not None and not isinstance(row, dict) else row

    def fetchall(self):
        rows = self._cursor.fetchall()
        return [dict(row) if not isinstance(row, dict) else row for row in rows]

    def __iter__(self):
        for row in self._cursor:
            yield dict(row) if not isinstance(row, dict) else row

    def rowcount(self):
        return self._cursor.rowcount

    @property
    def description(self):
        return self._cursor.description


class CompatConnection:
    def __init__(self, raw):
        self.raw = raw

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            if exc_type is None:
                self.raw.commit()
            else:
                self.raw.rollback()
        finally:
            self.raw.close()
        return False

    def commit(self):
        self.raw.commit()

    def rollback(self):
        self.raw.rollback()

    def close(self):
        self.raw.close()

    def execute(self, sql, params=()):
        # SQLite schema-inspection command translated to PostgreSQL metadata.
        pragma = re.match(r"\s*PRAGMA\s+table_info\((\w+)\)\s*;?\s*$", sql, re.I)
        if USE_POSTGRES and pragma:
            table = pragma.group(1)
            cur = self.raw.cursor(cursor_factory=RealDictCursor)
            cur.execute(
                """SELECT ordinal_position - 1 AS cid, column_name AS name,
                          data_type AS type, 0 AS notnull, column_default AS dflt_value,
                          CASE WHEN is_identity='YES' OR column_default LIKE 'nextval%%'
                               THEN 1 ELSE 0 END AS pk
                   FROM information_schema.columns
                   WHERE table_schema = current_schema() AND table_name = %s
                   ORDER BY ordinal_position""",
                (table,)
            )
            return CompatCursor(cur)

        if USE_POSTGRES:
            query = sql.replace("?", "%s")
            # Add RETURNING id for invoice inserts because the original code reads lastrowid.
            invoice_insert = bool(re.match(r"\s*INSERT\s+INTO\s+invoices\s*\(", query, re.I))
            if invoice_insert and "RETURNING" not in query.upper():
                query = query.rstrip().rstrip(";") + " RETURNING id"
            cur = self.raw.cursor(cursor_factory=RealDictCursor)
            cur.execute(query, params or ())
            lastrowid = None
            if invoice_insert:
                returned = cur.fetchone()
                if returned:
                    lastrowid = returned.get("id")
            return CompatCursor(cur, lastrowid)

        cur = self.raw.execute(sql, params or ())
        return CompatCursor(cur, getattr(cur, "lastrowid", None))

    def executescript(self, script):
        if not USE_POSTGRES:
            return self.raw.executescript(script)
        cur = self.raw.cursor(cursor_factory=RealDictCursor)
        # The schema script contains simple CREATE TABLE statements only.
        statements = [part.strip() for part in script.split(";") if part.strip()]
        for statement in statements:
            statement = re.sub(
                r"\bINTEGER\s+PRIMARY\s+KEY\b",
                "SERIAL PRIMARY KEY",
                statement,
                flags=re.I
            )
            statement = statement.replace("REAL", "DOUBLE PRECISION")
            cur.execute(statement)
        return CompatCursor(cur)


def connect():
    if USE_POSTGRES:
        if not DATABASE_URL:
            raise RuntimeError("DATABASE_URL is missing")
        url = DATABASE_URL
        # Neon requires SSL; append it if the connection URL has no sslmode.
        if "sslmode=" not in url:
            url += ("&" if "?" in url else "?") + "sslmode=require"
        raw = psycopg2.connect(url, connect_timeout=15)
        return CompatConnection(raw)

    db_directory = os.path.dirname(os.path.abspath(DB_PATH))
    os.makedirs(db_directory, exist_ok=True)
    raw = sqlite3.connect(DB_PATH, timeout=30)
    raw.row_factory = sqlite3.Row
    raw.execute("PRAGMA foreign_keys = ON")
    return CompatConnection(raw)


def hashpw(password):
    # Retained for compatibility with the existing starter project.
    # Replace with Argon2/bcrypt before production deployment.
    return hashlib.sha256(password.encode("utf-8")).hexdigest()


def init_db():
    with connect() as c:
        c.executescript("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                active INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS sellers (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                address TEXT,
                bank_account TEXT,
                bank_name TEXT,
                ifsc TEXT,
                pan TEXT,
                msme TEXT,
                email TEXT,
                phone TEXT,
                state TEXT DEFAULT 'Uttar Pradesh',
                gstin TEXT,
                qr_code TEXT,
                active INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS invoices (
                id INTEGER PRIMARY KEY,
                invoice_no TEXT UNIQUE NOT NULL,
                invoice_date TEXT,
                created_by INTEGER,
                seller_id INTEGER,
                client_name TEXT,
                client_address TEXT,
                candidate_name TEXT,
                designation TEXT,
                doj TEXT,
                salary REAL,
                description TEXT,
                amount REAL,
                status TEXT DEFAULT 'Draft',
                remark TEXT DEFAULT '',
                payment_status TEXT NOT NULL DEFAULT 'Due',
                invoice_type TEXT NOT NULL DEFAULT 'Non-GST',
                client_gstin TEXT,
                client_state TEXT,
                place_of_supply TEXT,
                gst_rate REAL DEFAULT 18,
                cgst_amount REAL DEFAULT 0,
                sgst_amount REAL DEFAULT 0,
                igst_amount REAL DEFAULT 0,
                total_amount REAL DEFAULT 0,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY(created_by) REFERENCES users(id),
                FOREIGN KEY(seller_id) REFERENCES sellers(id)
            );

            CREATE TABLE IF NOT EXISTS audit (
                id INTEGER PRIMARY KEY,
                invoice_id INTEGER,
                user_id INTEGER,
                action TEXT,
                at TEXT DEFAULT CURRENT_TIMESTAMP
            );
        """)

        # Migration for existing databases
        columns = {
            row["name"]
            for row in c.execute("PRAGMA table_info(users)").fetchall()
        }

        if "full_name" not in columns:
            c.execute("ALTER TABLE users ADD COLUMN full_name TEXT")

        seller_columns = {
            row["name"] for row in c.execute("PRAGMA table_info(sellers)").fetchall()
        }
        if "qr_code" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN qr_code TEXT")
        if "company_logo" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN company_logo TEXT")
        if "state" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN state TEXT DEFAULT 'Uttar Pradesh'")
        if "gstin" not in seller_columns:
            c.execute("ALTER TABLE sellers ADD COLUMN gstin TEXT")

        invoice_columns = {
            row["name"] for row in c.execute("PRAGMA table_info(invoices)").fetchall()
        }
        if "remark" not in invoice_columns:
            c.execute("ALTER TABLE invoices ADD COLUMN remark TEXT DEFAULT ''")
        if "payment_status" not in invoice_columns:
            c.execute("ALTER TABLE invoices ADD COLUMN payment_status TEXT NOT NULL DEFAULT 'Due'")
        collaboration_columns = {
            "remark_admin": "TEXT DEFAULT ''",
            "remark_user": "TEXT DEFAULT ''",
            "payment_status_admin": "TEXT",
            "payment_status_user": "TEXT NOT NULL DEFAULT 'Due'",
            "remark_admin_by": "INTEGER",
            "remark_user_by": "INTEGER",
        }
        for column_name, column_type in collaboration_columns.items():
            if column_name not in invoice_columns:
                c.execute(f"ALTER TABLE invoices ADD COLUMN {column_name} {column_type}")

        # Keep existing admin-entered values visible after upgrading.
        c.execute("""
            UPDATE invoices
            SET remark_admin = COALESCE(NULLIF(remark_admin, ''), remark, ''),
                payment_status_admin = COALESCE(NULLIF(payment_status_admin, ''), payment_status, 'Due')
        """)
        invoice_gst_columns = {
            "invoice_type": "TEXT NOT NULL DEFAULT 'Non-GST'",
            "client_gstin": "TEXT",
            "client_state": "TEXT",
            "place_of_supply": "TEXT",
            "gst_rate": "REAL DEFAULT 18",
            "cgst_amount": "REAL DEFAULT 0",
            "sgst_amount": "REAL DEFAULT 0",
            "igst_amount": "REAL DEFAULT 0",
            "total_amount": "REAL DEFAULT 0"
        }
        for column_name, column_type in invoice_gst_columns.items():
            if column_name not in invoice_columns:
                c.execute(f"ALTER TABLE invoices ADD COLUMN {column_name} {column_type}")
        c.execute("UPDATE invoices SET total_amount = amount WHERE total_amount IS NULL OR total_amount = 0")

        # Existing users initially use their username as full name.
        c.execute("""
            UPDATE users
            SET full_name = username
            WHERE full_name IS NULL OR TRIM(full_name) = ''
        """)

        # Create initial Admin only if no user exists.
        if not c.execute(
            "SELECT id FROM users LIMIT 1"
        ).fetchone():

            admin_username = os.getenv("ADMIN_USERNAME", "admin")
            admin_password = os.getenv(
                "ADMIN_PASSWORD",
                "ChangeMe123!"
            )

            c.execute("""
                INSERT INTO users
                    (username, full_name, password_hash, role)
                VALUES (?, ?, ?, ?)
            """, (
                admin_username,
                admin_username,
                hashpw(admin_password),
                "admin"
            ))

        c.commit()


@app.on_event("startup")
def startup():
    init_db()
    migrate_legacy_seller_images()


# =========================================================
# AUTHENTICATION
# =========================================================

def current_user(request: Request):
    user_id = request.session.get("uid")

    if not user_id:
        return None

    with connect() as c:
        return c.execute("""
            SELECT * FROM users
            WHERE id = ? AND active = 1
        """, (user_id,)).fetchone()


def require_user(request: Request):
    user = current_user(request)

    if not user:
        raise HTTPException(
            status_code=401,
            detail="Please log in"
        )

    return user


def admin_only(user):
    if user["role"] != "admin":
        raise HTTPException(
            status_code=403,
            detail="Admin access required"
        )


# =========================================================
# AUTOMATIC INVOICE / VOUCHER NUMBER
# Format: D.S-20261021-12:00
# =========================================================

def generate_invoice_number(full_name, conn):
    now = datetime.now(ZoneInfo("Asia/Kolkata"))

    # Divyanshu Srivastava -> D.S
    words = re.findall(
        r"[A-Za-z0-9]+",
        (full_name or "").strip()
    )

    initials = ".".join(
        word[0].upper() for word in words
    )

    if not initials:
        initials = "U"

    # Example: D.S-20261021-12:00
    base = f"{initials}-{now.strftime('%Y%m%d-%H:%M')}"

    invoice_no = base
    counter = 2

    # Avoid duplicate invoice numbers within the same minute.
    while conn.execute(
        "SELECT 1 FROM invoices WHERE invoice_no = ?",
        (invoice_no,)
    ).fetchone():

        invoice_no = f"{base}-{counter:02d}"
        counter += 1

    return invoice_no


# =========================================================
# DASHBOARD
# =========================================================

@app.get("/", response_class=HTMLResponse)
def home(request: Request):
    user = current_user(request)

    if not user:
        return RedirectResponse("/login", status_code=302)

    with connect() as c:
        if user["role"] == "admin":

            invoices = c.execute("""
                SELECT
                    i.*,
                    s.name AS seller_name,
                    u.username,
                    u.full_name,
                    admin_editor.full_name AS remark_admin_by_name,
                    user_editor.full_name AS remark_user_by_name
                FROM invoices i
                LEFT JOIN sellers s ON s.id = i.seller_id
                LEFT JOIN users u ON u.id = i.created_by
                LEFT JOIN users admin_editor ON admin_editor.id = i.remark_admin_by
                LEFT JOIN users user_editor ON user_editor.id = i.remark_user_by
                ORDER BY i.id DESC
            """).fetchall()

            sellers = c.execute("""
                SELECT * FROM sellers
                ORDER BY name
            """).fetchall()

            users = c.execute("""
                SELECT id, username, full_name, role, active
                FROM users
                ORDER BY id
            """).fetchall()

        else:

            invoices = c.execute("""
                SELECT
                    i.*,
                    s.name AS seller_name,
                    u.username,
                    u.full_name,
                    admin_editor.full_name AS remark_admin_by_name,
                    user_editor.full_name AS remark_user_by_name
                FROM invoices i
                LEFT JOIN sellers s ON s.id = i.seller_id
                LEFT JOIN users u ON u.id = i.created_by
                LEFT JOIN users admin_editor ON admin_editor.id = i.remark_admin_by
                LEFT JOIN users user_editor ON user_editor.id = i.remark_user_by
                WHERE i.created_by = ?
                ORDER BY i.id DESC
            """, (user["id"],)).fetchall()

            sellers = c.execute("""
                SELECT * FROM sellers
                WHERE active = 1
                ORDER BY name
            """).fetchall()

            users = []

    return templates.TemplateResponse(request, "index.html", {
            "user": user,
            "invoices": invoices,
            "sellers": sellers,
            "users": users,
            "today": date.today().isoformat(),
            "indian_states": INDIAN_STATES
        
        })


# =========================================================
# LOGIN / LOGOUT
# =========================================================

@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request):
    return templates.TemplateResponse(request, "login.html", {
            "error": ""
        
        })


@app.post("/login")
def login(
    request: Request,
    username: str = Form(...),
    password: str = Form(...)
):
    with connect() as c:
        user = c.execute("""
            SELECT * FROM users
            WHERE username = ? AND active = 1
        """, (username.strip(),)).fetchone()

    if not user or user["password_hash"] != hashpw(password):
        return templates.TemplateResponse(request, "login.html", {
            "error": "Invalid username or password"
            
        }, status_code=401)

    request.session.clear()
    request.session["uid"] = user["id"]

    return RedirectResponse("/", status_code=303)


@app.post("/logout")
def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login", status_code=303)


# =========================================================
# ADMIN: CREATE USER
# =========================================================

@app.post("/users")
def create_user(
    request: Request,
    full_name: str = Form(...),
    username: str = Form(...),
    password: str = Form(...),
    role: str = Form("user"),
    user=Depends(require_user)
):
    admin_only(user)

    full_name = full_name.strip()
    username = username.strip()

    if not full_name or not username:
        raise HTTPException(
            status_code=400,
            detail="Full name and username are required"
        )

    if len(password) < 8:
        raise HTTPException(
            status_code=400,
            detail="Password must be at least 8 characters"
        )

    if role not in ("user", "admin"):
        role = "user"

    try:
        with connect() as c:
            c.execute("""
                INSERT INTO users
                    (full_name, username, password_hash, role)
                VALUES (?, ?, ?, ?)
            """, (
                full_name,
                username,
                hashpw(password),
                role
            ))
            c.commit()

    except (sqlite3.IntegrityError, psycopg2.IntegrityError):
        raise HTTPException(
            status_code=400,
            detail="Username already exists"
        )

    return RedirectResponse("/", status_code=303)


# =========================================================
# ADMIN: CREATE SELLER PROFILE
# =========================================================

def save_qr_upload(qr_file: UploadFile | None) -> str | None:
    """Validate an uploaded logo/QR image and store it in the DB as a data URI.

    The existing DB columns are TEXT, so this works with both SQLite and
    PostgreSQL without adding a separate media service or schema migration.
    """
    if not qr_file or not qr_file.filename:
        return None

    allowed_mime = {
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".webp": "image/webp",
    }
    ext = os.path.splitext(qr_file.filename.lower())[1]
    if ext not in allowed_mime:
        raise HTTPException(400, "Image must be PNG, JPG, JPEG, or WEBP")

    content = qr_file.file.read(MAX_QR_BYTES + 1)
    if len(content) > MAX_QR_BYTES:
        raise HTTPException(400, "Image must be 3 MB or smaller")
    if not content:
        return None

    signatures = {
        ".png": content.startswith(b"\x89PNG\r\n\x1a\n"),
        ".jpg": content.startswith(b"\xff\xd8\xff"),
        ".jpeg": content.startswith(b"\xff\xd8\xff"),
        ".webp": len(content) >= 12 and content[:4] == b"RIFF" and content[8:12] == b"WEBP",
    }
    if not signatures.get(ext, False):
        raise HTTPException(400, "Uploaded file does not appear to be a valid image")

    encoded = base64.b64encode(content).decode("ascii")
    return f"data:{allowed_mime[ext]};base64,{encoded}"


def migrate_legacy_seller_images():
    """Convert old /static/uploads paths to DB data URIs when files still exist."""
    with connect() as c:
        sellers = c.execute(
            "SELECT id, qr_code, company_logo FROM sellers"
        ).fetchall()
        for seller in sellers:
            updates = {}
            for column in ("qr_code", "company_logo"):
                value = seller.get(column)
                if not value or not value.startswith("/static/uploads/"):
                    continue
                filename = os.path.basename(value)
                old_path = os.path.join(UPLOAD_DIR, filename)
                if not os.path.isfile(old_path):
                    # The file was already removed by an ephemeral deployment.
                    # User can re-upload it once; future deployments will retain it.
                    continue
                try:
                    with open(old_path, "rb") as image_file:
                        content = image_file.read(MAX_QR_BYTES + 1)
                    if not content or len(content) > MAX_QR_BYTES:
                        continue
                    ext = os.path.splitext(filename.lower())[1]
                    mime = {".png": "image/png", ".jpg": "image/jpeg",
                            ".jpeg": "image/jpeg", ".webp": "image/webp"}.get(ext)
                    if not mime:
                        continue
                    updates[column] = f"data:{mime};base64," + base64.b64encode(content).decode("ascii")
                except OSError:
                    continue
            if updates:
                assignments = ", ".join(f"{column} = ?" for column in updates)
                params = list(updates.values()) + [seller["id"]]
                c.execute(f"UPDATE sellers SET {assignments} WHERE id = ?", params)
        c.commit()


@app.post("/users/{user_id}/edit")
def edit_user(
    user_id: int,
    full_name: str = Form(...),
    username: str = Form(...),
    role: str = Form("user"),
    active: str = Form("1"),
    new_password: str = Form(""),
    user=Depends(require_user),
):
    """Admin can edit account details and set a new password; existing passwords are never exposed."""
    admin_only(user)
    full_name = full_name.strip()
    username = username.strip()
    if not full_name or not username:
        raise HTTPException(status_code=400, detail="Full name and username are required")
    if role not in ("user", "admin"):
        raise HTTPException(status_code=400, detail="Invalid role")
    is_active = 1 if active == "1" else 0
    if new_password and len(new_password) < 8:
        raise HTTPException(status_code=400, detail="New password must be at least 8 characters")

    with connect() as c:
        target = c.execute("SELECT id, role, active FROM users WHERE id = ?", (user_id,)).fetchone()
        if not target:
            raise HTTPException(status_code=404, detail="User not found")

        # Do not allow an admin to lock themselves out or remove the last active admin.
        if user_id == int(user["id"]):
            role = "admin"
            is_active = 1
        if target["role"] == "admin" and target["active"] and (role != "admin" or not is_active):
            admins = c.execute("SELECT COUNT(*) AS n FROM users WHERE role = 'admin' AND active = 1").fetchone()
            if admins and admins["n"] <= 1:
                raise HTTPException(status_code=400, detail="Cannot deactivate or demote the last active admin")

        try:
            if new_password:
                c.execute("UPDATE users SET full_name = ?, username = ?, role = ?, active = ?, password_hash = ? WHERE id = ?",
                          (full_name, username, role, is_active, hashpw(new_password), user_id))
            else:
                c.execute("UPDATE users SET full_name = ?, username = ?, role = ?, active = ? WHERE id = ?",
                          (full_name, username, role, is_active, user_id))
            c.commit()
        except (sqlite3.IntegrityError, psycopg2.IntegrityError):
            raise HTTPException(status_code=400, detail="Username already exists")
    return RedirectResponse("/#user-management", status_code=303)


@app.post("/account/change-password")
def change_own_password(
    current_password: str = Form(...),
    new_password: str = Form(...),
    confirm_password: str = Form(...),
    user=Depends(require_user),
):
    """Allow a signed-in user to change their own password after verifying the current one."""
    if len(new_password) < 8:
        raise HTTPException(status_code=400, detail="New password must be at least 8 characters")
    if new_password != confirm_password:
        raise HTTPException(status_code=400, detail="New password and confirmation do not match")
    if new_password == current_password:
        raise HTTPException(status_code=400, detail="New password must be different from the current password")

    with connect() as c:
        record = c.execute("SELECT password_hash FROM users WHERE id = ?", (int(user["id"]),)).fetchone()
        if not record or record["password_hash"] != hashpw(current_password):
            raise HTTPException(status_code=400, detail="Current password is incorrect")
        c.execute("UPDATE users SET password_hash = ? WHERE id = ?", (hashpw(new_password), int(user["id"])))
        c.commit()

    return RedirectResponse("/?password_changed=1", status_code=303)


@app.post("/users/{user_id}/delete")
def delete_user(user_id: int, user=Depends(require_user)):
    """Admin-only user deletion. Protect current/last admin and invoice history."""
    admin_only(user)
    if int(user["id"]) == user_id:
        raise HTTPException(status_code=400, detail="You cannot delete your own account while signed in")

    with connect() as c:
        target = c.execute("SELECT id, username, role FROM users WHERE id = ?", (user_id,)).fetchone()
        if not target:
            raise HTTPException(status_code=404, detail="User not found")

        if target["role"] == "admin":
            admins = c.execute("SELECT COUNT(*) AS n FROM users WHERE role = 'admin' AND active = 1").fetchone()
            if admins and admins["n"] <= 1:
                raise HTTPException(status_code=400, detail="Cannot delete the last active admin")

        linked = c.execute("SELECT COUNT(*) AS n FROM invoices WHERE created_by = ?", (user_id,)).fetchone()
        if linked and linked["n"] > 0:
            raise HTTPException(
                status_code=409,
                detail="This user has invoices. Delete or reassign those invoices first; historical invoice records are protected."
            )

        c.execute("DELETE FROM users WHERE id = ?", (user_id,))
        c.commit()

    return RedirectResponse("/", status_code=303)


@app.post("/sellers")
def create_seller(
    request: Request,
    name: str = Form(...),
    address: str = Form(""),
    bank_account: str = Form(""),
    bank_name: str = Form(""),
    ifsc: str = Form(""),
    pan: str = Form(""),
    msme: str = Form(""),
    email: str = Form(""),
    phone: str = Form(""),
    state: str = Form("Uttar Pradesh"),
    gstin: str = Form(""),
    qr_file: UploadFile | None = File(None),
    logo_file: UploadFile | None = File(None),
    user=Depends(require_user)
):
    admin_only(user)
    if state not in INDIAN_STATES:
        raise HTTPException(400, "Select a valid seller state")
    gstin = gstin.strip().upper()
    if gstin and not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", gstin):
        raise HTTPException(400, "Supplier GSTIN format is invalid")
    qr_code = save_qr_upload(qr_file)
    company_logo = save_qr_upload(logo_file)
    with connect() as c:
        c.execute("""
            INSERT INTO sellers
                (name, address, bank_account, bank_name, ifsc, pan, msme, email, phone, state, gstin, qr_code, company_logo)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            name.strip(), address, bank_account, bank_name, ifsc,
            pan, msme, email, phone, state, gstin.strip().upper(), qr_code, company_logo
        ))
        c.commit()
    return RedirectResponse("/", status_code=303)


@app.post("/sellers/{seller_id}/edit")
def edit_seller(
    seller_id: int,
    request: Request,
    name: str = Form(...),
    address: str = Form(""),
    bank_account: str = Form(""),
    bank_name: str = Form(""),
    ifsc: str = Form(""),
    pan: str = Form(""),
    msme: str = Form(""),
    email: str = Form(""),
    phone: str = Form(""),
    state: str = Form("Uttar Pradesh"),
    gstin: str = Form(""),
    qr_file: UploadFile | None = File(None),
    logo_file: UploadFile | None = File(None),
    user=Depends(require_user)
):
    admin_only(user)
    if state not in INDIAN_STATES:
        raise HTTPException(400, "Select a valid seller state")
    gstin = gstin.strip().upper()
    if gstin and not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", gstin):
        raise HTTPException(400, "Supplier GSTIN format is invalid")
    with connect() as c:
        existing = c.execute("SELECT * FROM sellers WHERE id = ?", (seller_id,)).fetchone()
        if not existing:
            raise HTTPException(404, "Seller profile not found")
        qr_code = save_qr_upload(qr_file) or existing["qr_code"]
        company_logo = save_qr_upload(logo_file) or existing["company_logo"]
        c.execute("""
            UPDATE sellers SET name=?, address=?, bank_account=?, bank_name=?,
                ifsc=?, pan=?, msme=?, email=?, phone=?, state=?, gstin=?, qr_code=?, company_logo=?
            WHERE id=?
        """, (name.strip(), address, bank_account, bank_name, ifsc, pan,
              msme, email, phone, state, gstin.strip().upper(), qr_code, company_logo, seller_id))
        c.commit()
    return RedirectResponse("/#seller-profiles", status_code=303)


@app.post("/sellers/{seller_id}/delete")
def delete_seller(
    seller_id: int,
    request: Request,
    user=Depends(require_user)
):
    admin_only(user)
    with connect() as c:
        seller = c.execute("SELECT id FROM sellers WHERE id = ?", (seller_id,)).fetchone()
        if not seller:
            raise HTTPException(404, "Seller profile not found")
        used = c.execute("SELECT 1 FROM invoices WHERE seller_id = ? LIMIT 1", (seller_id,)).fetchone()
        if used:
            # Keep historical invoice references intact; hide this seller from new invoices.
            c.execute("UPDATE sellers SET active = 0 WHERE id = ?", (seller_id,))
        else:
            c.execute("DELETE FROM sellers WHERE id = ?", (seller_id,))
        c.commit()
    return RedirectResponse("/#seller-profiles", status_code=303)


# =========================================================
# CREATE INVOICE
# =========================================================

@app.post("/invoices")
def create_invoice(
    request: Request,
    invoice_no: str = Form(""),
    invoice_date: str = Form(...),
    seller_id: int = Form(...),
    client_name: str = Form(...),
    client_address: str = Form(""),
    candidate_name: str = Form(...),
    designation: str = Form(""),
    doj: str = Form(""),
    salary: float = Form(0),
    description: str = Form("Recruitment / Manpower Supply"),
    amount: float = Form(...),
    invoice_type: str = Form("Non-GST"),
    client_gstin: str = Form(""),
    client_state: str = Form(""),
    gst_rate: float = Form(18),
    user=Depends(require_user)
):
    if salary < 0 or amount < 0:
        raise HTTPException(400, "Salary and amount cannot be negative")
    if invoice_type not in ("GST", "Non-GST"):
        raise HTTPException(400, "Invalid invoice type")

    cgst_amount = sgst_amount = igst_amount = 0.0
    place_of_supply = client_state.strip() if client_state else ""
    total_amount = round(amount, 2)

    with connect() as c:
        seller = c.execute("SELECT * FROM sellers WHERE id = ? AND active = 1", (seller_id,)).fetchone()
        if not seller:
            raise HTTPException(400, "Select a valid seller")

        if invoice_type == "GST":
            if not seller["gstin"]:
                raise HTTPException(400, "Add Seller GSTIN in Seller Profile before creating a GST invoice")
            if not seller["state"] or client_state not in INDIAN_STATES:
                raise HTTPException(400, "Select valid Supplier and Hospital states")
            if round(float(gst_rate), 2) != 18.0:
                raise HTTPException(400, "This invoice setup is configured for 18% GST")
            if client_gstin and not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", client_gstin.strip().upper()):
                raise HTTPException(400, "Hospital GSTIN format is invalid")
            place_of_supply = client_state
            tax = round(amount * float(gst_rate) / 100, 2)
            if seller["state"].strip().lower() == client_state.strip().lower():
                cgst_amount = round(tax / 2, 2)
                sgst_amount = round(tax - cgst_amount, 2)
            else:
                igst_amount = tax
            total_amount = round(amount + cgst_amount + sgst_amount + igst_amount, 2)

        if not invoice_no.strip():
            invoice_no = generate_invoice_number(user["full_name"] or user["username"], c)
        else:
            invoice_no = invoice_no.strip()

        try:
            cursor = c.execute("""
                INSERT INTO invoices (
                    invoice_no, invoice_date, created_by, seller_id, client_name,
                    client_address, candidate_name, designation, doj, salary,
                    description, amount, invoice_type, client_gstin, client_state,
                    place_of_supply, gst_rate, cgst_amount, sgst_amount, igst_amount, total_amount
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                invoice_no, invoice_date, user["id"], seller_id, client_name,
                client_address, candidate_name, designation, doj, salary,
                description, amount, invoice_type, client_gstin.strip().upper(),
                client_state, place_of_supply, float(gst_rate), cgst_amount,
                sgst_amount, igst_amount, total_amount
            ))
            invoice_id = cursor.lastrowid
            c.execute("INSERT INTO audit (invoice_id, user_id, action) VALUES (?, ?, ?)",
                      (invoice_id, user["id"], "created"))
            c.commit()
        except (sqlite3.IntegrityError, psycopg2.IntegrityError):
            raise HTTPException(400, "Invoice number already exists")

    return RedirectResponse("/", status_code=303)


# =========================================================
# EDIT INVOICE
# =========================================================

@app.post("/invoices/{iid}/edit")
def edit_invoice(
    iid: int,
    request: Request,
    invoice_date: str = Form(...),
    seller_id: int = Form(...),
    client_name: str = Form(...),
    client_address: str = Form(""),
    candidate_name: str = Form(...),
    designation: str = Form(""),
    doj: str = Form(""),
    salary: float = Form(0),
    description: str = Form(""),
    amount: float = Form(...),
    status: str = Form("Draft"),
    user=Depends(require_user)
):
    if salary < 0 or amount < 0:
        raise HTTPException(
            status_code=400,
            detail="Salary and amount cannot be negative"
        )

    if status not in ("Draft", "Issued", "Cancelled"):
        status = "Draft"

    with connect() as c:
        invoice = c.execute("""
            SELECT * FROM invoices WHERE id = ?
        """, (iid,)).fetchone()

        if not invoice:
            raise HTTPException(404, "Invoice not found")

        if (
            user["role"] != "admin"
            and invoice["created_by"] != user["id"]
        ):
            raise HTTPException(403, "Not allowed")

        seller = c.execute("""
            SELECT id FROM sellers
            WHERE id = ? AND active = 1
        """, (seller_id,)).fetchone()

        if not seller:
            raise HTTPException(400, "Invalid seller")

        c.execute("""
            UPDATE invoices
            SET invoice_date = ?,
                seller_id = ?,
                client_name = ?,
                client_address = ?,
                candidate_name = ?,
                designation = ?,
                doj = ?,
                salary = ?,
                description = ?,
                amount = ?,
                status = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
        """, (
            invoice_date,
            seller_id,
            client_name,
            client_address,
            candidate_name,
            designation,
            doj,
            salary,
            description,
            amount,
            status,
            iid
        ))

        c.execute("""
            INSERT INTO audit
                (invoice_id, user_id, action)
            VALUES (?, ?, ?)
        """, (iid, user["id"], "edited"))

        c.commit()

    return RedirectResponse("/", status_code=303)


# =========================================================
# VIEW / PRINT INVOICE
# =========================================================

@app.post("/invoices/{iid}/payment-details")
def update_invoice_payment_details(
    iid: int,
    remark: str = Form(""),
    payment_status: str = Form("Due"),
    user=Depends(require_user),
):
    """Admins and invoice owners can independently update their own remark/payment status."""
    allowed_statuses = {"Due", "Not Due", "Received"}
    if payment_status not in allowed_statuses:
        raise HTTPException(status_code=400, detail="Invalid payment status")

    remark = remark.strip()[:2000]
    with connect() as c:
        invoice = c.execute(
            "SELECT id, created_by FROM invoices WHERE id = ?", (iid,)
        ).fetchone()
        if not invoice:
            raise HTTPException(status_code=404, detail="Invoice not found")

        if user["role"] == "admin":
            c.execute("""
                UPDATE invoices
                SET remark_admin = ?, payment_status_admin = ?,
                    remark_admin_by = ?, remark = ?, payment_status = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (remark, payment_status, user["id"], remark, payment_status, iid))
        else:
            if invoice["created_by"] != user["id"]:
                raise HTTPException(status_code=403, detail="You can update only your own invoices")
            c.execute("""
                UPDATE invoices
                SET remark_user = ?, payment_status_user = ?,
                    remark_user_by = ?, updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
            """, (remark, payment_status, user["id"], iid))
        c.commit()
    return RedirectResponse("/#invoices", status_code=303)


@app.post("/invoices/{iid}/delete")
def delete_invoice(iid: int, user=Depends(require_user)):
    """Allow admins to permanently delete an invoice and its audit entries."""
    admin_only(user)
    with connect() as c:
        invoice = c.execute("SELECT id FROM invoices WHERE id = ?", (iid,)).fetchone()
        if not invoice:
            raise HTTPException(status_code=404, detail="Invoice not found")
        # Audit rows are not foreign-key cascaded in the existing schema.
        c.execute("DELETE FROM audit WHERE invoice_id = ?", (iid,))
        c.execute("DELETE FROM invoices WHERE id = ?", (iid,))
        c.commit()
    return RedirectResponse("/", status_code=303)


@app.get("/invoice/{iid}", response_class=HTMLResponse)
def invoice_view(
    iid: int,
    request: Request,
    user=Depends(require_user)
):
    with connect() as c:
        invoice = c.execute("""
            SELECT
                i.*,
                s.name AS seller_name,
                s.address AS seller_address,
                s.bank_account,
                s.bank_name,
                s.ifsc,
                s.pan,
                s.msme,
                s.email,
                s.phone,
                s.state AS seller_state,
                s.gstin AS seller_gstin,
                s.qr_code,
                s.company_logo,
                u.username,
                u.full_name
            FROM invoices i
            JOIN sellers s ON s.id = i.seller_id
            JOIN users u ON u.id = i.created_by
            WHERE i.id = ?
        """, (iid,)).fetchone()

    if not invoice:
        raise HTTPException(404, "Invoice not found")

    if (
        user["role"] != "admin"
        and invoice["created_by"] != user["id"]
    ):
        raise HTTPException(403, "Not allowed")

    return templates.TemplateResponse(request, "invoice.html", {
            "user": user,
            "i": invoice
        
        })


# =========================================================
# CSV EXPORT
# Admin: all invoices
# User: own invoices only
# =========================================================

@app.get("/export.csv")
def export_csv(user=Depends(require_user)):
    with connect() as c:
        query = """
            SELECT
                i.invoice_no,
                i.invoice_date,
                u.username AS created_by,
                u.full_name AS created_by_name,
                s.name AS seller_name,
                s.address AS seller_address,
                s.bank_account,
                s.bank_name,
                s.ifsc,
                s.pan,
                s.msme,
                i.client_name,
                i.client_address,
                i.candidate_name,
                i.designation,
                i.doj,
                i.salary,
                i.description,
                i.amount,
                i.status,
                i.remark,
                i.payment_status,
                i.updated_at
            FROM invoices i
            LEFT JOIN users u ON u.id = i.created_by
            LEFT JOIN sellers s ON s.id = i.seller_id
        """

        if user["role"] != "admin":
            query += " WHERE i.created_by = ?"
            rows = c.execute(
                query + " ORDER BY i.id DESC",
                (user["id"],)
            ).fetchall()
        else:
            rows = c.execute(
                query + " ORDER BY i.id DESC"
            ).fetchall()

    stream = io.StringIO()
    writer = csv.writer(stream)

    if rows:
        writer.writerow(rows[0].keys())
        for row in rows:
            writer.writerow([row[key] for key in row.keys()])
    else:
        writer.writerow([
            "invoice_no",
            "invoice_date",
            "created_by",
            "seller_name",
            "client_name",
            "candidate_name",
            "doj",
            "salary",
            "amount",
            "status",
            "remark",
            "payment_status"
        ])

    content = "\ufeff" + stream.getvalue()

    return StreamingResponse(
        iter([content]),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition":
                "attachment; filename=recruitment_invoices.csv"
        }
    )
