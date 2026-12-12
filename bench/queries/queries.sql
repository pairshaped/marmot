-- func: user_id
-- cardinality: one
select id from app_users where id = @id;

-- func: club_id_by_subdomain
-- cardinality: one
select id from app_clubs where subdomain = @subdomain;

-- func: event_id_in_club
-- cardinality: one
select id from app_events where club_id = @club_id and id = @id;

-- func: sponsor_count
-- cardinality: one
select count(*) from app_sponsors where club_id = @club_id;

-- func: tag_count
-- cardinality: one
select count(*) from app_tags where club_id = @club_id;

-- func: tax_count
-- cardinality: one
select count(*) from app_taxes where province = @province;

-- func: club_ancestor_sum
-- cardinality: one
with recursive parents(id, parent_id) as (
    select id, parent_id from app_clubs where id = @id
    union all
    select c.id, c.parent_id from app_clubs c inner join parents p on p.parent_id = c.id
) select coalesce(sum(id), 0) from parents;

-- func: fee_count_in_clubs
-- cardinality: one
select count(*) from app_fees where club_id in (@club_a, @club_b, @club_c) and active = @active;

-- func: product_count
-- cardinality: one
select count(*) from app_products where club_id = @club_id and active = @active and product_type in (@type_a, @type_b);

-- func: addon_count
-- cardinality: one
select count(*) from app_addons where addonable_id = @addonable_id and addonable_type = @addonable_type;

-- func: fee_id
-- cardinality: one
select id from app_fees where id = @id;

-- func: club_id
-- cardinality: one
select id from app_clubs where id = @id;

-- func: product_id
-- cardinality: one
select id from app_products where id = @id;

-- func: custom_field_count
-- cardinality: one
select count(*) from app_custom_fields where club_id = @club_id;

-- func: event_custom_field_count
-- cardinality: one
select count(*) from app_event_custom_fields where event_id = @event_id;

-- func: discount_count
-- cardinality: one
select count(*) from app_discounts where club_id = @club_id and active = @active;

-- func: discount_item_count
-- cardinality: one
select count(*) from app_discount_items where item_id = @item_id and item_type = @item_type;

-- func: branding_palette_id
-- cardinality: one
select id from app_branding_palettes where id = @id;

-- func: admin_alert_count
-- cardinality: one
select count(*) from app_admin_alerts where (country = @country or country is null) and (club_type = @club_type or club_type is null);

-- func: config_problem_count
-- cardinality: one
select count(*) from app_config_problems where club_id = @club_id and ignored = @ignored;

-- func: event_count
-- cardinality: one
select count(*) from app_events where club_id = @club_id;

-- func: event_counter
-- cardinality: one
select counter from app_events where id = @id;

-- func: bump_event
update app_events set counter = counter + 1, name = @name where id = @id;
