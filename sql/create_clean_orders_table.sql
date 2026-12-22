create table if not exists stg_clean_pharmacy_orders (
    order_id varchar(20) primary key,
    drug_code varchar(20) not null,
    hcp_name varchar(120) not null,
    territory varchar(20) not null,
    vials_qty int not null,
    unit_price_usd numeric(10, 2) not null,
    rebate_pct numeric(5, 2) not null,
    gross_amount_usd numeric(12, 2) not null,
    net_amount_usd numeric(12, 2) not null,
    order_date date not null,
    order_status varchar(20) not null,
    loaded_at timestamp not null default current_timestamp
);