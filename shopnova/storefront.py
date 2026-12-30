"""Customer shopping experience. All order writes go through the shared business service."""
from decimal import Decimal
from uuid import uuid4

from flask import Blueprint, flash, redirect, render_template, request, session, url_for

from . import service
from .seed import CATEGORIES


def make_storefront(pool):
    store = Blueprint('store', __name__)

    @store.app_context_processor
    def shopping_context():
        return {'categories': CATEGORIES, 'cart_count': sum(session.get('cart', {}).values())}

    def cart_data(conn):
        cart = session.get('cart', {})
        if not cart:
            return [], Decimal('0.00')
        rows = conn.execute('SELECT * FROM products WHERE id=ANY(%s) ORDER BY id', ([int(key) for key in cart],)).fetchall()
        for row in rows:
            row['quantity'] = cart[str(row['id'])]
            row['line_total'] = row['price'] * row['quantity']
        return rows, sum((row['line_total'] for row in rows), Decimal('0.00'))

    @store.get('/')
    def home():
        with pool.connection() as conn:
            featured = conn.execute('SELECT * FROM products WHERE featured ORDER BY id LIMIT 8').fetchall()
            arrivals = conn.execute("SELECT * FROM products WHERE sku LIKE 'SN-%' ORDER BY id DESC LIMIT 4").fetchall()
        return render_template('store/home.html', featured=featured, arrivals=arrivals)

    @store.get('/products')
    def catalog():
        query = request.args.get('q','').strip()[:120]
        category = request.args.get('category','')
        sort = request.args.get('sort','featured')
        ordering = {'featured':'featured DESC,id', 'price-asc':'price ASC,id', 'price-desc':'price DESC,id', 'newest':'id DESC'}.get(sort,'featured DESC,id')
        params = ['DEMO-%',f'%{query}%',f'%{query}%',f'%{query}%']
        # Hide the simulator's generic products from the customer catalog.
        # They remain available to the API and administration screens.
        where = 'sku NOT LIKE %s AND (name ILIKE %s OR brand ILIKE %s OR description ILIKE %s)'
        if category in CATEGORIES:
            where += ' AND category=%s'
            params.append(category)
        else:
            category = ''
        with pool.connection() as conn:
            products = conn.execute(f'SELECT * FROM products WHERE {where} ORDER BY {ordering} LIMIT 200',params).fetchall()
        return render_template('store/catalog.html',products=products,selected_category=category,query=query,sort=sort)

    @store.get('/products/<int:product_id>')
    def product(product_id):
        with pool.connection() as conn:
            product = conn.execute('SELECT * FROM products WHERE id=%s',(product_id,)).fetchone()
            if not product:
                raise service.BusinessError('This product could not be found',404)
            related = conn.execute('SELECT * FROM products WHERE category=%s AND id<>%s ORDER BY featured DESC,id LIMIT 4',(product['category'],product_id)).fetchall()
        return render_template('store/product.html',product=product,related=related)

    @store.route('/cart',methods=['GET','POST'])
    def cart():
        if request.method == 'POST':
            product_id = service.positive_int(request.form.get('product_id'),'Product ID')
            action = request.form.get('action','add')
            basket = dict(session.get('cart',{}))
            key = str(product_id)
            if action == 'remove':
                basket.pop(key,None)
                flash('Item removed from your bag.')
            else:
                quantity = service.positive_int(request.form.get('quantity',1),'Quantity',1000)
                with pool.connection() as conn:
                    if not conn.execute('SELECT id FROM products WHERE id=%s',(product_id,)).fetchone():
                        raise service.BusinessError('This product is no longer available',404)
                if key not in basket and len(basket)>=50:
                    raise service.BusinessError('Your bag can contain up to 50 different products')
                basket[key] = min(1000,basket.get(key,0)+quantity) if action=='add' else quantity
                flash('Added to your bag.' if action=='add' else 'Your bag has been updated.')
            session['cart'] = basket
            session.pop('checkout_key',None)
            # Only allow known internal destinations, never a posted arbitrary redirect.
            return redirect(url_for('store.cart') if request.form.get('destination')=='cart' else request.referrer if request.referrer and request.referrer.startswith(request.host_url) else url_for('store.cart'),303)
        with pool.connection() as conn:
            items,total = cart_data(conn)
        return render_template('store/cart.html',items=items,total=total)

    @store.route('/checkout',methods=['GET','POST'])
    def checkout():
        with pool.connection() as conn:
            items,total = cart_data(conn)
            if not items:
                return redirect(url_for('store.cart'))
            if request.method=='POST':
                key = session.get('checkout_key')
                if not key or request.form.get('request_key')!=key:
                    raise service.BusinessError('Please refresh checkout before placing your order')
                name = service.text_field(request.form.get('name'),'Full name')
                email = service.text_field(request.form.get('email'),'Email',254).lower()
                address = service.text_field(request.form.get('address'),'Street address',250)
                city = service.text_field(request.form.get('city'),'City')
                postal = service.text_field(request.form.get('postal_code'),'Postal code',24)
                country = service.text_field(request.form.get('country'),'Country',80)
                # Serialize checkout for one email to avoid a race on the unique customer.
                conn.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s,1))',(email,))
                customer = conn.execute('SELECT id FROM customers WHERE email=%s',(email,)).fetchone()
                if not customer:
                    customer = service.create_customer(conn,{'name':name,'email':email})
                order,created = service.create_order(conn,{'customer_id':customer['id'],'request_key':key,
                    'items':[{'product_id':item['id'],'quantity':item['quantity']} for item in items]})
                if created:
                    conn.execute('INSERT INTO order_delivery(order_id,recipient,address,city,postal_code,country) VALUES (%s,%s,%s,%s,%s,%s)',(order['id'],name,address,city,postal,country))
            else:
                session.setdefault('checkout_key',str(uuid4()))
                return render_template('store/checkout.html',items=items,total=total,request_key=session['checkout_key'])
        # Only clear the bag after the transaction committed successfully.
        session['cart'] = {}
        session.pop('checkout_key',None)
        session['my_orders'] = list(dict.fromkeys([order['id']]+session.get('my_orders',[])))[:30]
        flash('You’re all set. Your order has been placed!')
        return redirect(url_for('store.order',order_id=order['id']),303)

    @store.get('/orders')
    def my_orders():
        ids = session.get('my_orders',[])
        with pool.connection() as conn:
            rows = conn.execute('''SELECT o.*, (SELECT sum(line_total) FROM order_items WHERE order_id=o.id) AS total,
                (SELECT count(*) FROM order_items WHERE order_id=o.id) AS item_count
                FROM orders o WHERE o.id=ANY(%s) ORDER BY o.id DESC''',(ids,)).fetchall() if ids else []
        return render_template('store/orders.html',orders=rows)

    @store.get('/orders/<int:order_id>')
    def order(order_id):
        if order_id not in session.get('my_orders',[]):
            raise service.BusinessError('This order is not associated with this browser. Visit My orders to find your purchases.',404)
        with pool.connection() as conn:
            row = service.get_order(conn,order_id)
            delivery = conn.execute('SELECT * FROM order_delivery WHERE order_id=%s',(order_id,)).fetchone()
        return render_template('store/order.html',order=row,delivery=delivery)

    return store
