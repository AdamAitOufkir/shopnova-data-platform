SET search_path TO shopnova, public;

CREATE OR REPLACE FUNCTION validate_order_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'created' THEN
            RAISE EXCEPTION 'Orders must start as created' USING ERRCODE = '23514';
        END IF;
    ELSE
        IF NEW.status IS DISTINCT FROM OLD.status AND NOT (
            (OLD.status = 'created' AND NEW.status IN ('paid', 'cancelled')) OR
            (OLD.status = 'paid' AND NEW.status IN ('shipped', 'refunded')) OR
            (OLD.status = 'shipped' AND NEW.status IN ('refunded'))
        ) THEN
            RAISE EXCEPTION 'Invalid order transition: % -> %', OLD.status, NEW.status USING ERRCODE = '23514';
        END IF;
        IF current_setting('shopnova.import_timestamp', true) IS DISTINCT FROM 'on' THEN
            NEW.updated_at = clock_timestamp();
        END IF;
    END IF;
    RETURN NEW;
END $$;
