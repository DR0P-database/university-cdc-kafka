-- Idempotent CDC setup for existing university_db (non-destructive for Lab 1-3)

DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOR tbl IN
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = 'public'
          AND tablename <> 'alembic_version'
    LOOP
        EXECUTE format('ALTER TABLE public.%I REPLICA IDENTITY FULL', tbl);
    END LOOP;
END;
$$;

-- Ensure future weekly attendance partitions also get REPLICA IDENTITY FULL
CREATE OR REPLACE FUNCTION public.ensure_attendance_partition(week DATE)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    partition_name TEXT;
BEGIN
    IF week IS NULL OR EXTRACT(ISODOW FROM week) <> 1 THEN
        RAISE EXCEPTION 'week must be a Monday' USING ERRCODE = '22023';
    END IF;
    partition_name := 'attendance_w_' || to_char(week, 'YYYYMMDD');
    IF to_regclass('public.' || partition_name) IS NOT NULL THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock(731031, 1);
    IF to_regclass('public.' || partition_name) IS NULL THEN
        EXECUTE format(
            'CREATE TABLE public.%I PARTITION OF public.attendance '
            'FOR VALUES FROM (%L) TO (%L)',
            partition_name, week, week + 7
        );
        EXECUTE format('ALTER TABLE public.%I REPLICA IDENTITY FULL', partition_name);
    END IF;
END;
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'pub') THEN
        CREATE PUBLICATION pub FOR ALL TABLES;
    END IF;
END;
$$;

ALTER PUBLICATION pub SET (publish_via_partition_root = true);
