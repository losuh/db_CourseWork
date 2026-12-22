\getenv owner SOURCE_USER
SET ROLE :"owner";

-- Existing customers retain their identity and may leave the name unset.
ALTER TABLE synthetic.users ADD COLUMN IF NOT EXISTS display_name text
    CHECK (display_name IS NULL OR char_length(btrim(display_name)) BETWEEN 1 AND 120);

GRANT INSERT (display_name), UPDATE (display_name) ON synthetic.users TO rental_app;
RESET ROLE;
