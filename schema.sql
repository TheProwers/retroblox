-- Esquema de RetroBlox (Postgres / Neon). El servidor lo ejecuta solo la primera vez que hace falta;
-- es seguro repetirlo (todo es "if not exists").
create table if not exists rb_users (
  id              uuid primary key default gen_random_uuid(),
  username        text not null,
  username_lc     text not null unique,
  pass_hash       text not null,
  created_at      timestamptz not null default now(),
  wallet          integer not null default 0 check (wallet >= 0),
  owned           text[] not null default '{}',
  equipped        jsonb not null default '{}'::jsonb,
  look            jsonb not null default '{}'::jsonb,
  display_name    text,
  display_lc      text,
  bio             text not null default '',
  name_changed_at timestamptz,
  settings        jsonb not null default '{}'::jsonb,
  last_reward_at  timestamptz
);
create unique index if not exists rb_users_display_lc_key on rb_users (display_lc) where display_lc is not null;
alter table rb_users add column if not exists last_hotel_at timestamptz;
