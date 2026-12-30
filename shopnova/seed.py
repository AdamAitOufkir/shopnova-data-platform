"""Small, repeatable retail catalog. Existing orders and custom products are preserved."""
import psycopg

CATEGORIES = ('Electronics', 'Home & living', 'Everyday carry', 'Clothing', 'Wellness')

# name, category, brand, price, photograph, description
CATALOG = [
    ('Studio Wireless Headphones', 'Electronics', 'SOUNDSTAGE', '89.00', 'headphones', 'Your own little world. Rich, balanced sound, soft over-ear cushions and up to 40 hours of listening. Includes a travel pouch and USB-C charging cable.'),
    ('The Everyday Backpack', 'Everyday carry', 'NORTHLINE', '64.00', 'backpack', 'A place for everything, wherever the day goes. A padded laptop sleeve, water-resistant finish and considered pockets in a clean 20L silhouette.'),
    ('Court Classic Sneakers', 'Clothing', 'FORM', '79.00', 'sneakers', 'A fresh take on the everyday sneaker. Soft lining, a supportive footbed and an easy-to-style profile for workdays and weekends.'),
    ('Portable Bluetooth Speaker', 'Electronics', 'SOUNDSTAGE', '49.00', 'speaker', 'A little speaker with a lot to say. Clear wireless audio, a carry-anywhere design and up to 12 hours of playback for your daily soundtrack.'),
    ('Everyday Ceramic Mug', 'Home & living', 'STILL', '18.00', 'mug', 'Make a little more of your morning. A comfortably weighted stoneware mug with a smooth glaze and generous 350ml capacity. Dishwasher safe.'),
    ('Insulated Water Bottle', 'Wellness', 'DAYBREAK', '28.00', 'bottle', 'Good hydration, wherever you go. Double-wall stainless steel keeps drinks cool, with a leak-resistant lid and easy-carry loop. 750ml capacity.'),
    ('Essential Cotton Tee', 'Clothing', 'FORM', '24.00', 'tee', 'The one you reach for again and again. Breathable cotton, a relaxed unisex fit and a substantial feel that gets softer with every wash.'),
    ('Linen Cushion Cover', 'Home & living', 'STILL', '26.00', 'cushion', 'An easy refresh for your favorite corner. Natural textured fabric in a calm neutral shade, with a concealed zipper. 45 × 45 cm; insert not included.'),
    ('Minimal Everyday Watch', 'Everyday carry', 'HOUR', '115.00', 'watch', 'Time, simply told. A clean dial, stainless-steel case and comfortable strap make this your everyday companion. Quartz movement.'),
    ('Pour-over Coffee Set', 'Home & living', 'STILL', '42.00', 'coffee', 'Slow mornings start here. A considered pour-over set for a clear, balanced cup. Includes a glass server and reusable stainless filter.'),
    ('Compact Mirrorless Camera', 'Electronics', 'FRAME', '249.00', 'camera', 'Capture the moments between the plans. A compact everyday camera with an intuitive layout and lightweight body. Includes a wrist strap.'),
    ('Leather Crossbody Bag', 'Everyday carry', 'NORTHLINE', '69.00', 'bag', 'Only the essentials. An adjustable crossbody silhouette with a zip closure and thoughtfully placed inner pocket for a lighter everyday.'),
    ('The Weekend Sunglasses', 'Everyday carry', 'FORM', '32.00', 'sunglasses', 'For brighter days ahead. A lightweight frame with UV-protective lenses and an understated silhouette. Protective pouch included.'),
    ('Balance Yoga Mat', 'Wellness', 'DAYBREAK', '38.00', 'yoga', 'A little space to reset. A supportive 6mm exercise mat with a grippy textured surface and simple carrying strap.'),
    ('Soft Knit Sweater', 'Clothing', 'FORM', '58.00', 'sweater', 'An extra layer of comfort. A soft-touch knit in an easy relaxed fit, finished with ribbed cuffs and a classic crew neckline.'),
    ('Focus Desk Lamp', 'Home & living', 'STILL', '54.00', 'lamp', 'Good light for your good ideas. An adjustable task lamp with a clean metal silhouette that fits right into your workspace.'),
    ('Everyday Canvas Tote', 'Everyday carry', 'NORTHLINE', '22.00', 'tote', 'Room for the little extras. A durable cotton canvas tote with long comfortable handles and a useful inner pocket.'),
    ('Mechanical Desk Keyboard', 'Electronics', 'KEYSPACE', '85.00', 'keyboard', 'Make room for a better desk day. A compact mechanical keyboard with tactile keys, a clean layout and a detachable USB-C cable.'),
    ('Botanical Hand Wash', 'Wellness', 'DAYBREAK', '16.00', 'skincare', 'A small daily ritual. A gently scented hand wash in a refillable pump bottle, formulated for everyday use. 300ml.'),
    ('Natural Scented Candle', 'Home & living', 'STILL', '24.00', 'candle', 'Set a softer pace. A warm, softly scented candle poured into a reusable glass vessel. Approximately 35 hours of burn time.'),
]


def seed():
    with psycopg.connect('') as conn:
        conn.execute('SET search_path TO shopnova, public')
        for index, (name, category, brand, price, image, description) in enumerate(CATALOG):
            conn.execute('''INSERT INTO products(sku,name,price,category,brand,description,image_url,featured)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(sku) DO NOTHING''',
                (f'SN-{index+1:04d}',name,price,category,brand,description,f'/static/images/{image}.jpg',index < 8))
    print('Storefront catalog ready (20 retail products; existing SKUs preserved)',flush=True)


if __name__ == '__main__':
    seed()
