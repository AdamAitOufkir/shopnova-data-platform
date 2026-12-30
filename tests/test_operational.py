"""Real PostgreSQL integration tests. Run inside the running application container.

Fixtures carry unique IDs and are removed after each test. No database reset.
"""
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import unittest
from uuid import uuid4

import psycopg
from shopnova import create_app


class OperationalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = create_app()
        cls.app.testing = True
        cls.pool = cls.app.extensions["db_pool"]

    @classmethod
    def tearDownClass(cls):
        cls.pool.close()

    def setUp(self):
        self.client = self.app.test_client()
        tag = uuid4().hex
        self.customer = self.client.post("/api/customers", json={"name": "Integration Customer", "email": f"{tag}@tests.shopnova.test"}).get_json()
        self.product = self.client.post("/api/products", json={"name": "Integration Product", "sku": tag, "price": "19.99"}).get_json()

    def tearDown(self):
        with self.pool.connection() as conn:
            conn.execute("DELETE FROM order_delivery WHERE order_id IN (SELECT id FROM orders WHERE customer_id=%s)", (self.customer["id"],))
            conn.execute("DELETE FROM order_status_history WHERE order_id IN (SELECT id FROM orders WHERE customer_id=%s)", (self.customer["id"],))
            conn.execute("DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE customer_id=%s)", (self.customer["id"],))
            conn.execute("DELETE FROM orders WHERE customer_id=%s", (self.customer["id"],))
            conn.execute("DELETE FROM customers WHERE id=%s", (self.customer["id"],))
            conn.execute("DELETE FROM products WHERE id=%s", (self.product["id"],))

    def payload(self, **updates):
        return {"customer_id": self.customer["id"], "items": [{"product_id": self.product["id"], "quantity": 3}], **updates}

    def order(self):
        response = self.client.post("/api/orders", json=self.payload())
        self.assertEqual(response.status_code, 201, response.get_json())
        return response.get_json()

    def test_health_and_html_pages(self):
        self.assertEqual(self.client.get("/health").get_json()["status"], "ok")
        for page in ("/orders", "/customers", "/products", "/orders/new"):
            self.assertEqual(self.client.get(page).status_code, 200)

    def test_complete_lifecycle_and_money(self):
        order = self.order()
        self.assertEqual(Decimal(order["total"]), Decimal("59.97"))
        self.assertEqual(order["status"], "created")
        for status in ("paid", "shipped", "refunded"):
            response = self.client.post(f"/api/orders/{order['id']}/status", json={"status": status})
            self.assertEqual(response.status_code, 200)
            order = response.get_json()
        self.assertEqual([h["to_status"] for h in order["history"]], ["created", "paid", "shipped", "refunded"])
        self.assertEqual(order["payment_state"], "refunded")
        self.assertIn("+00:00", order["updated_at"])
        self.assertEqual(self.client.get(f"/admin/orders/{order['id']}").status_code, 200)

    def test_invalid_transition_and_cancellation(self):
        order = self.order()
        path = f"/api/orders/{order['id']}/status"
        self.assertEqual(self.client.post(path, json={"status": "shipped"}).status_code, 409)
        self.assertEqual(self.client.post(path, json={"status": "cancelled"}).status_code, 200)
        self.assertEqual(self.client.post(path, json={"status": "paid"}).status_code, 409)
        self.assertEqual(len(self.client.get(f"/api/orders/{order['id']}").get_json()["history"]), 2)

    def test_order_retry_and_conflicting_key(self):
        data = self.payload(request_key=str(uuid4()))
        first = self.client.post("/api/orders", json=data)
        second = self.client.post("/api/orders", json=data)
        self.assertEqual(first.status_code, 201)
        self.assertEqual(second.status_code, 200)
        self.assertEqual(first.get_json()["id"], second.get_json()["id"])
        data["items"][0]["quantity"] = 4
        self.assertEqual(self.client.post("/api/orders", json=data).status_code, 409)

    def test_concurrent_order_retry(self):
        data = self.payload(request_key=str(uuid4()))
        def send(_):
            with self.app.test_client() as client:
                response = client.post("/api/orders", json=data)
                return response.status_code, response.get_json()["id"]
        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(send, range(2)))
        self.assertEqual(sorted(code for code, _ in results), [200, 201])
        self.assertEqual(results[0][1], results[1][1])

    def test_concurrent_status_retry_has_one_history_entry(self):
        order = self.order()
        def send(_):
            with self.app.test_client() as client:
                return client.post(f"/api/orders/{order['id']}/status", json={"status": "paid"}).status_code
        with ThreadPoolExecutor(max_workers=2) as executor:
            self.assertEqual(list(executor.map(send, range(2))), [200, 200])
        detail = self.client.get(f"/api/orders/{order['id']}").get_json()
        self.assertEqual(len(detail["history"]), 2)

    def test_missing_product_rolls_back_header_lines_and_history(self):
        key = str(uuid4())
        response = self.client.post("/api/orders", json=self.payload(request_key=key, items=[
            {"product_id": self.product["id"], "quantity": 1}, {"product_id": 9223372036854775807, "quantity": 1}]))
        self.assertEqual(response.status_code, 404)
        with self.pool.connection() as conn:
            self.assertEqual(conn.execute("SELECT count(*) AS n FROM orders WHERE request_key=%s", (key,)).fetchone()["n"], 0)
            self.assertEqual(conn.execute("SELECT count(*) AS n FROM order_items WHERE product_id=%s", (self.product["id"],)).fetchone()["n"], 0)

    def test_constraints_reject_bad_direct_sql(self):
        order = self.order()
        for sql, values, error in [
            ("UPDATE products SET price=-1 WHERE id=%s", (self.product["id"],), psycopg.errors.CheckViolation),
            ("UPDATE orders SET status='shipped' WHERE id=%s", (order["id"],), psycopg.errors.CheckViolation),
            ("UPDATE orders SET customer_id=9223372036854775807 WHERE id=%s", (order["id"],), psycopg.errors.ForeignKeyViolation),
            ("UPDATE order_items SET quantity=0 WHERE order_id=%s", (order["id"],), psycopg.errors.CheckViolation),
        ]:
            with self.assertRaises(error):
                with self.pool.connection() as conn:
                    conn.execute(sql, values)
        detail = self.client.get(f"/api/orders/{order['id']}").get_json()
        self.assertEqual(detail["status"], "created")
        self.assertEqual(len(detail["history"]), 1)

    def test_price_snapshot(self):
        order = self.order()
        with self.pool.connection() as conn:
            conn.execute("UPDATE products SET price=99.99 WHERE id=%s", (self.product["id"],))
        detail = self.client.get(f"/api/orders/{order['id']}").get_json()
        self.assertEqual(Decimal(detail["total"]), Decimal("59.97"))

    def test_duplicate_email_sku_and_recovery(self):
        self.assertEqual(self.client.post("/api/customers", json={"name": "Duplicate", "email": self.customer["email"].upper()}).status_code, 409)
        self.assertEqual(self.client.post("/api/products", json={"name": "Duplicate", "sku": self.product["sku"], "price": "1"}).status_code, 409)
        self.assertEqual(self.client.get("/health").status_code, 200)

    def test_validation_never_uses_float_money(self):
        for value in ("NaN", "Infinity", "0", "-1", "0.001", "10000000000", None, {}, True):
            response = self.client.post("/api/products", json={"name": "Invalid", "sku": uuid4().hex, "price": value})
            self.assertEqual(response.status_code, 400, value)
        for quantity in (0, -1, True, 1.5, "1.0", 1001):
            response = self.client.post("/api/orders", json=self.payload(items=[{"product_id": self.product["id"], "quantity": quantity}]))
            self.assertEqual(response.status_code, 400, quantity)

    def test_bad_json_and_missing_records(self):
        for value in ([], None, "string", 42):
            self.assertEqual(self.client.post("/api/orders", data=__import__('json').dumps(value), content_type="application/json").status_code, 400)
        self.assertEqual(self.client.post("/api/orders", data="{", content_type="application/json").status_code, 400)
        self.assertEqual(self.client.get("/api/orders/9223372036854775807").status_code, 404)
        self.assertEqual(self.client.get("/api/products?limit=501").status_code, 400)
        self.assertEqual(self.client.get("/api/customers?offset=-1").status_code, 400)

    def test_duplicate_products_and_empty_order(self):
        for items in ([], [{"product_id": self.product["id"], "quantity": 1}] * 2):
            self.assertEqual(self.client.post("/api/orders", json=self.payload(items=items)).status_code, 400)

    def test_html_forms_require_csrf(self):
        self.assertEqual(self.client.post("/customers", data={"name": "Blocked", "email": "blocked@example.test"}).status_code, 400)

    def test_storefront_bag_and_checkout_persist_delivery(self):
        self.assertEqual(self.client.get('/').status_code, 200)
        self.assertEqual(self.client.get('/products').status_code, 200)
        self.assertEqual(self.client.get(f'/products/{self.product["id"]}').status_code, 200)
        with self.client.session_transaction() as browser:
            token = browser['csrf']
        response = self.client.post('/cart', data={'csrf_token':token,'product_id':self.product['id'],'quantity':'2','destination':'cart'})
        self.assertEqual(response.status_code,303)
        self.assertIn(b'39.98',self.client.get('/cart').data)
        self.assertEqual(self.client.get('/checkout').status_code,200)
        with self.client.session_transaction() as browser:
            key=browser['checkout_key']
        response=self.client.post('/checkout',data={'csrf_token':token,'request_key':key,'name':'Checkout Recipient',
            'email':self.customer['email'],'address':'12 Test Street','city':'Casablanca','postal_code':'20000','country':'Morocco'})
        self.assertEqual(response.status_code,303)
        self.assertEqual(self.client.get(response.location).status_code,200)
        self.assertIn(b'39.98',self.client.get('/orders').data)
        with self.client.session_transaction() as browser:
            self.assertEqual(browser['cart'],{})
            order_id=browser['my_orders'][0]
        with self.pool.connection() as conn:
            delivery=conn.execute('SELECT * FROM order_delivery WHERE order_id=%s',(order_id,)).fetchone()
            self.assertEqual(delivery['city'],'Casablanca')
            conn.execute('DELETE FROM order_delivery WHERE order_id=%s',(order_id,))
        stranger=self.app.test_client()
        self.assertEqual(stranger.get(f'/orders/{order_id}').status_code,404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
