import atexit
from datetime import date, datetime
from decimal import Decimal
import hmac
import logging
import os
import secrets
from uuid import UUID, uuid4

from flask import Flask, jsonify, redirect, render_template, request, session, url_for
from flask.json.provider import DefaultJSONProvider
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from werkzeug.exceptions import BadRequest, HTTPException, UnsupportedMediaType

from . import service


class JSONProvider(DefaultJSONProvider):
    def default(self, obj):
        if isinstance(obj, (datetime, date)):
            return obj.isoformat()
        if isinstance(obj, (Decimal, UUID)):
            return str(obj)
        return super().default(obj)


def create_app():
    app = Flask(__name__)
    app.json = JSONProvider(app)
    app.config.update(SECRET_KEY=os.environ.get("SECRET_KEY", "shopnova-local-development-only"),
                      MAX_CONTENT_LENGTH=64 * 1024, SESSION_COOKIE_SAMESITE="Lax",
                      SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_NAME="shopnova_session")
    logging.basicConfig(level=logging.INFO)
    pool = ConnectionPool("", min_size=1, max_size=4, timeout=5, open=True,
        kwargs={"row_factory": dict_row, "connect_timeout": 3,
                "options": "-c search_path=shopnova,public -c statement_timeout=5000 -c lock_timeout=3000 -c idle_in_transaction_session_timeout=10000"},
        check=ConnectionPool.check_connection)
    app.extensions["db_pool"] = pool
    atexit.register(pool.close)

    @app.context_processor
    def form_context():
        if "csrf" not in session:
            session["csrf"] = secrets.token_hex(32)
        return {"csrf_token": session["csrf"]}

    @app.before_request
    def protect_forms():
        if request.method == "POST" and not request.path.startswith("/api/"):
            if not hmac.compare_digest(session.get("csrf", "missing"), request.form.get("csrf_token", "")):
                raise service.BusinessError("Form expired; reload the page and try again", 400)

    def error_response(message, status):
        if request.path.startswith("/api/") or request.path == "/health":
            return jsonify(error=message), status
        return render_template("error.html", message=message), status

    @app.errorhandler(service.BusinessError)
    def business_error(exc):
        return error_response(str(exc), exc.status)

    @app.errorhandler(psycopg.IntegrityError)
    def integrity_error(exc):
        app.logger.info("Database constraint rejected request: %s", exc.diag.constraint_name)
        if isinstance(exc, psycopg.errors.UniqueViolation):
            return error_response("Email or SKU already exists", 409)
        return error_response("Database constraint rejected this change", 400)

    @app.errorhandler(psycopg.OperationalError)
    @app.errorhandler(PoolTimeout)
    def database_unavailable(exc):
        app.logger.warning("Database unavailable: %s", type(exc).__name__)
        return error_response("Database unavailable; inspect PostgreSQL and application logs, then retry", 503)

    @app.errorhandler(psycopg.errors.QueryCanceled)
    @app.errorhandler(psycopg.errors.LockNotAvailable)
    @app.errorhandler(psycopg.errors.DeadlockDetected)
    def database_busy(exc):
        return error_response("Database busy; retry the request", 503)

    @app.errorhandler(HTTPException)
    def http_error(exc):
        return error_response(exc.description, exc.code)

    def json_data():
        try:
            data = request.get_json()
        except (BadRequest, UnsupportedMediaType):
            raise service.BusinessError("Send a valid JSON object with Content-Type: application/json") from None
        if not isinstance(data, dict):
            raise service.BusinessError("Request body must be a JSON object")
        return data

    def list_rows(conn, table):
        # Table identifiers come only from this hard-coded allowlist.
        if table not in ("customers", "products", "orders"):
            raise ValueError("Unknown table")
        limit = service.positive_int(request.args.get("limit", "100"), "limit", 500)
        try:
            offset = int(request.args.get("offset", "0"))
        except ValueError:
            raise service.BusinessError("offset must be a nonnegative integer") from None
        if not 0 <= offset <= 10000000:
            raise service.BusinessError("offset must be between 0 and 10000000")
        query = request.args.get("q", "").strip()[:120]
        if table == "orders":
            return conn.execute("""SELECT o.*, c.name AS customer_name,
                COALESCE((SELECT sum(line_total) FROM order_items WHERE order_id=o.id),0) AS total
                FROM orders o JOIN customers c ON c.id=o.customer_id
                ORDER BY o.created_at DESC,o.id DESC LIMIT %s OFFSET %s""", (limit, offset)).fetchall()
        field = "email" if table == "customers" else "sku"
        return conn.execute(f"SELECT * FROM {table} WHERE name ILIKE %s OR {field} ILIKE %s ORDER BY id DESC LIMIT %s OFFSET %s",
                            (f"%{query}%", f"%{query}%", limit, offset)).fetchall()

    @app.get("/health")
    def health():
        with pool.connection() as conn:
            conn.execute("SELECT 1 FROM shopnova.orders LIMIT 1")
        return jsonify(status="ok", database="reachable", schema="shopnova")

    @app.get("/admin")
    def home():
        return redirect(url_for("orders"))

    @app.get("/admin/orders")
    def orders():
        with pool.connection() as conn:
            rows = list_rows(conn, "orders")
        return render_template("orders.html", orders=rows, active="orders")

    @app.route("/customers", methods=["GET", "POST"])
    @app.route("/admin/customers", methods=["GET", "POST"])
    def customers():
        with pool.connection() as conn:
            if request.method == "POST":
                service.create_customer(conn, request.form)
                return redirect(url_for("customers"), 303)
            rows = list_rows(conn, "customers")
        return render_template("catalog.html", kind="customers", rows=rows, active="customers")

    @app.route("/admin/products", methods=["GET", "POST"])
    def products():
        with pool.connection() as conn:
            if request.method == "POST":
                service.create_product(conn, request.form)
                return redirect(url_for("products"), 303)
            rows = list_rows(conn, "products")
        return render_template("catalog.html", kind="products", rows=rows, active="products")

    @app.route("/orders/new", methods=["GET", "POST"])
    @app.route("/admin/orders/new", methods=["GET", "POST"])
    def new_order():
        with pool.connection() as conn:
            if request.method == "POST":
                ids, quantities = request.form.getlist("product_id"), request.form.getlist("quantity")
                if len(ids) != len(quantities):
                    raise service.BusinessError("Every product needs a quantity")
                data = {"customer_id": request.form.get("customer_id"), "request_key": request.form.get("request_key"),
                        "items": [{"product_id": p, "quantity": q} for p, q in zip(ids, quantities)]}
                order, _ = service.create_order(conn, data)
                return redirect(url_for("order_detail", order_id=order["id"]), 303)
            customers = conn.execute("SELECT id,name,email FROM customers ORDER BY id DESC LIMIT 100").fetchall()
            products = conn.execute("SELECT id,name,sku,price FROM products ORDER BY name LIMIT 500").fetchall()
        return render_template("new_order.html", customers=customers, products=products, request_key=uuid4(), active="orders")

    @app.get("/admin/orders/<int:order_id>")
    def order_detail(order_id):
        with pool.connection() as conn:
            order = service.get_order(conn, order_id)
        return render_template("detail.html", order=order, active="orders")

    @app.post("/orders/<int:order_id>/status")
    @app.post("/admin/orders/<int:order_id>/status")
    def update_status(order_id):
        with pool.connection() as conn:
            service.change_status(conn, order_id, request.form.get("status"))
        return redirect(url_for("order_detail", order_id=order_id), 303)

    @app.route("/api/customers", methods=["GET", "POST"])
    @app.route("/api/products", methods=["GET", "POST"])
    def api_catalog():
        table = request.path.rsplit("/", 1)[-1]
        with pool.connection() as conn:
            if request.method == "GET":
                return jsonify(list_rows(conn, table))
            data = json_data()
            row = service.create_customer(conn, data) if table == "customers" else service.create_product(conn, data)
            return jsonify(row), 201

    @app.route("/api/orders", methods=["GET", "POST"])
    def api_orders():
        with pool.connection() as conn:
            if request.method == "GET":
                return jsonify(list_rows(conn, "orders"))
            row, created = service.create_order(conn, json_data())
            return jsonify(row), 201 if created else 200

    @app.get("/api/orders/<int:order_id>")
    def api_order(order_id):
        with pool.connection() as conn:
            return jsonify(service.get_order(conn, order_id))

    @app.post("/api/orders/<int:order_id>/status")
    def api_status(order_id):
        with pool.connection() as conn:
            return jsonify(service.change_status(conn, order_id, json_data().get("status")))

    from .storefront import make_storefront
    app.register_blueprint(make_storefront(pool))
    return app
