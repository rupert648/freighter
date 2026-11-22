-- Upgrades an index database created before Freighter recorded per-version publication metadata.
-- Safe to run more than once. New databases get these columns from init-index-db.sql.
alter table crate_versions
    add column if not exists created_at         timestamptz,
    add column if not exists published_by_id    integer,
    add column if not exists published_by_login text,
    add column if not exists crate_size         bigint,
    add column if not exists description        text,
    add column if not exists documentation      text,
    add column if not exists homepage           text,
    add column if not exists license            text,
    add column if not exists repository         text;
