use databas::relational::{Decimal, Value};
use databas::session::Session;

use crate::{BenchError, Kind, Outcome, Result, Rng, Scale, last_name, sql};

pub fn run(
    session: &mut Session<'_>,
    rng: &mut Rng,
    scale: Scale,
    home: i32,
    stock_district: i32,
    kind: Kind,
) -> Result<Outcome> {
    match kind {
        Kind::NewOrder => new_order(session, rng, scale, home),
        Kind::Payment => payment(session, rng, scale, home),
        Kind::OrderStatus => order_status(session, rng, scale, home),
        Kind::Delivery => delivery(session, rng, scale, home),
        Kind::StockLevel => stock_level(session, rng, home, stock_district),
    }
}

fn new_order(session: &mut Session<'_>, rng: &mut Rng, scale: Scale, home: i32) -> Result<Outcome> {
    let district = rng.int(1, scale.districts);
    let customer = rng.nurand(1023, 1, scale.customers);
    let line_count = rng.int(5, 15);
    let invalid = rng.int(1, 100) == 1;
    let mut lines = Vec::new();
    let mut all_local = true;
    for number in 1..=line_count {
        let item = if invalid && number == line_count {
            scale.items + 1
        } else {
            rng.nurand(8191, 1, scale.items)
        };
        let supply_warehouse = if scale.warehouses > 1 && rng.int(1, 100) == 1 {
            all_local = false;
            other_warehouse(rng, scale.warehouses, home)
        } else {
            home
        };
        lines.push((number, item, supply_warehouse, rng.int(1, 10)));
    }

    sql::transaction(session, move |session| {
        let warehouse = one_row(
            sql::rows(
                session,
                "SELECT w_tax FROM warehouse WHERE w_id = $1;",
                &[Value::Integer(home)],
            )?,
            "New-Order warehouse",
        )?;
        let warehouse_tax = decimal_at(&warehouse, 0, "New-Order warehouse tax")?;

        // Take the district write lock before reading the number it reserves.
        sql::execute(
            session,
            "UPDATE district SET d_next_o_id = d_next_o_id + 1 \
             WHERE d_w_id = $1 AND d_id = $2;",
            &[Value::Integer(home), Value::Integer(district)],
        )?;
        let district_row = one_row(
            sql::rows(
                session,
                "SELECT d_next_o_id - 1, d_tax FROM district WHERE d_w_id = $1 AND d_id = $2;",
                &[Value::Integer(home), Value::Integer(district)],
            )?,
            "New-Order district",
        )?;
        let order_id = integer_at(&district_row, 0, "New-Order next order id")?;
        let district_tax = decimal_at(&district_row, 1, "New-Order district tax")?;

        let customer_row = one_row(
            sql::rows(
                session,
                "SELECT c_discount, c_last, c_credit FROM customer \
                 WHERE c_w_id = $1 AND c_d_id = $2 AND c_id = $3;",
                &[Value::Integer(home), Value::Integer(district), Value::Integer(customer)],
            )?,
            "New-Order customer",
        )?;
        let discount = decimal_at(&customer_row, 0, "New-Order customer discount")?;
        text_at(&customer_row, 1, "New-Order customer last name")?;
        text_at(&customer_row, 2, "New-Order customer credit")?;

        sql::execute(
            session,
            "INSERT INTO orders \
             (o_w_id, o_d_id, o_id, o_c_id, o_entry_d, o_ol_cnt, o_all_local) \
             VALUES ($1, $2, $3, $4, $5, $6, $7);",
            &[
                Value::Integer(home),
                Value::Integer(district),
                Value::Integer(order_id),
                Value::Integer(customer),
                sql::now()?,
                Value::Integer(line_count),
                Value::Integer(i32::from(all_local)),
            ],
        )?;
        sql::execute(
            session,
            "INSERT INTO new_order (no_w_id, no_d_id, no_o_id) VALUES ($1, $2, $3);",
            &[Value::Integer(home), Value::Integer(district), Value::Integer(order_id)],
        )?;

        let dist_column = district_column(district)?;
        let item_sql = format!(
            "SELECT i.i_price, s.s_quantity, s.{dist_column} \
             FROM item AS i JOIN stock AS s ON s.s_i_id = i.i_id \
             WHERE i.i_id = $1 AND s.s_w_id = $2;"
        );
        let mut subtotal = Decimal::new(0, 0).map_err(decimal_error)?;
        for (number, item, supply_warehouse, quantity) in lines {
            let item_rows = sql::rows(
                session,
                &item_sql,
                &[Value::Integer(item), Value::Integer(supply_warehouse)],
            )?;
            if item_rows.is_empty() && invalid && number == line_count {
                return Ok(Outcome::ExpectedRollback);
            }
            let item_row = one_row(item_rows, "New-Order item and stock")?;
            let price = decimal_at(&item_row, 0, "New-Order item price")?;
            let stock_quantity = integer_at(&item_row, 1, "New-Order stock quantity")?;
            let dist_info = text_value_at(&item_row, 2, "New-Order district stock data")?;
            let amount = price.checked_mul(Decimal::from(quantity)).map_err(decimal_error)?;
            subtotal = subtotal.checked_add(amount).map_err(decimal_error)?;
            let adjusted_quantity = if stock_quantity >= quantity + 10 {
                stock_quantity - quantity
            } else {
                stock_quantity - quantity + 91
            };
            sql::execute(
                session,
                "UPDATE stock SET s_quantity = $1, s_ytd = s_ytd + $2, \
                 s_order_cnt = s_order_cnt + 1, s_remote_cnt = s_remote_cnt + $3 \
                 WHERE s_w_id = $4 AND s_i_id = $5;",
                &[
                    Value::Integer(adjusted_quantity),
                    Value::Integer(quantity),
                    Value::Integer(i32::from(supply_warehouse != home)),
                    Value::Integer(supply_warehouse),
                    Value::Integer(item),
                ],
            )?;
            sql::execute(
                session,
                "INSERT INTO order_line \
                 (ol_w_id, ol_d_id, ol_o_id, ol_number, ol_i_id, ol_supply_w_id, \
                  ol_quantity, ol_amount, ol_dist_info) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9);",
                &[
                    Value::Integer(home),
                    Value::Integer(district),
                    Value::Integer(order_id),
                    Value::Integer(number),
                    Value::Integer(item),
                    Value::Integer(supply_warehouse),
                    Value::Integer(quantity),
                    Value::Decimal(amount),
                    dist_info,
                ],
            )?;
        }

        let one = Decimal::from(1);
        let tax_factor = one
            .checked_add(warehouse_tax)
            .and_then(|value| value.checked_add(district_tax))
            .map_err(decimal_error)?;
        let discount_factor = one.checked_sub(discount).map_err(decimal_error)?;
        let total = subtotal
            .checked_mul(tax_factor)
            .and_then(|value| value.checked_mul(discount_factor))
            .map_err(decimal_error)?;
        std::hint::black_box(total);
        Ok(Outcome::Committed)
    })
}

fn payment(session: &mut Session<'_>, rng: &mut Rng, scale: Scale, home: i32) -> Result<Outcome> {
    let district = rng.int(1, scale.districts);
    let remote = scale.warehouses > 1 && rng.int(1, 100) <= 15;
    let customer_warehouse =
        if remote { other_warehouse(rng, scale.warehouses, home) } else { home };
    let customer_district = if remote { rng.int(1, scale.districts) } else { district };
    let by_name = rng.int(1, 100) <= 60;
    let customer_id = (!by_name).then(|| rng.nurand(1023, 1, scale.customers));
    let customer_last =
        by_name.then(|| last_name(rng.nurand(255, 0, scale.customers.min(1000) - 1)));
    let amount_cents = i64::from(rng.int(100, 500_000));

    sql::transaction(session, move |session| {
        let amount = sql::money(amount_cents)?;
        // Take write locks before reading the unchanged names for history.
        sql::execute(
            session,
            "UPDATE warehouse SET w_ytd = w_ytd + $1 WHERE w_id = $2;",
            &[amount.clone(), Value::Integer(home)],
        )?;
        sql::execute(
            session,
            "UPDATE district SET d_ytd = d_ytd + $1 WHERE d_w_id = $2 AND d_id = $3;",
            &[amount.clone(), Value::Integer(home), Value::Integer(district)],
        )?;
        let warehouse = one_row(
            sql::rows(
                session,
                "SELECT w_name FROM warehouse WHERE w_id = $1;",
                &[Value::Integer(home)],
            )?,
            "Payment warehouse",
        )?;
        let warehouse_name = text_at(&warehouse, 0, "Payment warehouse name")?.to_owned();
        let district_row = one_row(
            sql::rows(
                session,
                "SELECT d_name FROM district WHERE d_w_id = $1 AND d_id = $2;",
                &[Value::Integer(home), Value::Integer(district)],
            )?,
            "Payment district",
        )?;
        let district_name = text_at(&district_row, 0, "Payment district name")?.to_owned();
        // Customer selection and bad-credit data still require a read before the update.
        let customer = select_customer(
            session,
            customer_warehouse,
            customer_district,
            customer_id,
            customer_last.as_deref(),
            "c_id, c_credit, c_data, c_balance, c_ytd_payment, c_payment_cnt",
            "Payment customer",
        )?;
        let customer_id = integer_at(&customer, 0, "Payment customer id")?;
        let credit = text_at(&customer, 1, "Payment customer credit")?.to_owned();
        let old_data = text_at(&customer, 2, "Payment customer data")?.to_owned();
        decimal_at(&customer, 3, "Payment customer balance")?;
        decimal_at(&customer, 4, "Payment customer year-to-date")?;
        integer_at(&customer, 5, "Payment customer payment count")?;
        if credit.trim_end() == "BC" {
            let prefix = format!(
                "{customer_id} {customer_district} {customer_warehouse} {district} {home} {amount_cents} | "
            );
            let data = truncate_chars(&(prefix + &old_data), 500);
            sql::execute(
                session,
                "UPDATE customer SET c_balance = c_balance - $1, \
                 c_ytd_payment = c_ytd_payment + $1, c_payment_cnt = c_payment_cnt + 1, \
                 c_data = $2 WHERE c_w_id = $3 AND c_d_id = $4 AND c_id = $5;",
                &[
                    amount.clone(),
                    Value::String(data),
                    Value::Integer(customer_warehouse),
                    Value::Integer(customer_district),
                    Value::Integer(customer_id),
                ],
            )?;
        } else {
            sql::execute(
                session,
                "UPDATE customer SET c_balance = c_balance - $1, \
                 c_ytd_payment = c_ytd_payment + $1, c_payment_cnt = c_payment_cnt + 1 \
                 WHERE c_w_id = $2 AND c_d_id = $3 AND c_id = $4;",
                &[
                    amount.clone(),
                    Value::Integer(customer_warehouse),
                    Value::Integer(customer_district),
                    Value::Integer(customer_id),
                ],
            )?;
        }
        sql::execute(
            session,
            "INSERT INTO history \
             (h_c_w_id, h_c_d_id, h_c_id, h_w_id, h_d_id, h_date, h_amount, h_data) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8);",
            &[
                Value::Integer(customer_warehouse),
                Value::Integer(customer_district),
                Value::Integer(customer_id),
                Value::Integer(home),
                Value::Integer(district),
                sql::now()?,
                amount,
                Value::String(format!("{warehouse_name}    {district_name}")),
            ],
        )?;
        Ok(Outcome::Committed)
    })
}

fn order_status(
    session: &mut Session<'_>,
    rng: &mut Rng,
    scale: Scale,
    home: i32,
) -> Result<Outcome> {
    let district = rng.int(1, scale.districts);
    let by_name = rng.int(1, 100) <= 60;
    let customer_id = (!by_name).then(|| rng.nurand(1023, 1, scale.customers));
    let customer_last =
        by_name.then(|| last_name(rng.nurand(255, 0, scale.customers.min(1000) - 1)));

    sql::transaction(session, move |session| {
        let customer = select_customer(
            session,
            home,
            district,
            customer_id,
            customer_last.as_deref(),
            "c_id, c_balance, c_ytd_payment, c_payment_cnt",
            "Order-Status customer",
        )?;
        let customer_id = integer_at(&customer, 0, "Order-Status customer id")?;
        decimal_at(&customer, 1, "Order-Status customer balance")?;
        decimal_at(&customer, 2, "Order-Status customer year-to-date")?;
        integer_at(&customer, 3, "Order-Status customer payment count")?;

        let latest = one_row(
            sql::rows(
                session,
                "SELECT o_id, o_entry_d, o_carrier_id, o_ol_cnt, o_all_local FROM orders \
                 WHERE o_w_id = $1 AND o_d_id = $2 AND o_c_id = $3 \
                 ORDER BY o_id DESC LIMIT 1;",
                &[Value::Integer(home), Value::Integer(district), Value::Integer(customer_id)],
            )?,
            "Order-Status latest order",
        )?;
        let order_id = integer_at(&latest, 0, "Order-Status order id")?;
        expect_width(&latest, 5, "Order-Status latest order")?;
        let lines = sql::rows(
            session,
            "SELECT ol_supply_w_id, ol_i_id, ol_quantity, ol_amount, ol_delivery_d \
             FROM order_line WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3 \
             ORDER BY ol_number;",
            &[Value::Integer(home), Value::Integer(district), Value::Integer(order_id)],
        )?;
        if lines.is_empty() || lines.iter().any(|row| row.len() != 5) {
            return Err(BenchError::new("malformed Order-Status order lines"));
        }
        std::hint::black_box(lines);
        Ok(Outcome::Committed)
    })
}

fn delivery(session: &mut Session<'_>, rng: &mut Rng, scale: Scale, home: i32) -> Result<Outcome> {
    let carrier = rng.int(1, 10);
    sql::transaction(session, move |session| {
        let delivered_at = sql::now()?;
        let mut skipped = 0_u32;
        for district in 1..=scale.districts {
            let pending = sql::rows(
                session,
                "SELECT no_o_id FROM new_order WHERE no_w_id = $1 AND no_d_id = $2 \
                 ORDER BY no_o_id LIMIT 1;",
                &[Value::Integer(home), Value::Integer(district)],
            )?;
            if pending.is_empty() {
                skipped += 1;
                continue;
            }
            let pending = one_row(pending, "Delivery pending order")?;
            let order_id = integer_at(&pending, 0, "Delivery order id")?;
            let order = one_row(
                sql::rows(
                    session,
                    "SELECT o_c_id FROM orders WHERE o_w_id = $1 AND o_d_id = $2 AND o_id = $3;",
                    &[Value::Integer(home), Value::Integer(district), Value::Integer(order_id)],
                )?,
                "Delivery order",
            )?;
            let customer_id = integer_at(&order, 0, "Delivery customer id")?;
            sql::execute(
                session,
                "DELETE FROM new_order WHERE no_w_id = $1 AND no_d_id = $2 AND no_o_id = $3;",
                &[Value::Integer(home), Value::Integer(district), Value::Integer(order_id)],
            )?;
            sql::execute(
                session,
                "UPDATE orders SET o_carrier_id = $1 \
                 WHERE o_w_id = $2 AND o_d_id = $3 AND o_id = $4;",
                &[
                    Value::Integer(carrier),
                    Value::Integer(home),
                    Value::Integer(district),
                    Value::Integer(order_id),
                ],
            )?;
            sql::execute(
                session,
                "UPDATE order_line SET ol_delivery_d = $1 \
                 WHERE ol_w_id = $2 AND ol_d_id = $3 AND ol_o_id = $4;",
                &[
                    delivered_at.clone(),
                    Value::Integer(home),
                    Value::Integer(district),
                    Value::Integer(order_id),
                ],
            )?;
            let total = one_row(
                sql::rows(
                    session,
                    "SELECT SUM(ol_amount) FROM order_line \
                     WHERE ol_w_id = $1 AND ol_d_id = $2 AND ol_o_id = $3;",
                    &[Value::Integer(home), Value::Integer(district), Value::Integer(order_id)],
                )?,
                "Delivery order total",
            )?;
            let total = decimal_value_at(&total, 0, "Delivery order total")?;
            sql::execute(
                session,
                "UPDATE customer SET c_balance = c_balance + $1, \
                 c_delivery_cnt = c_delivery_cnt + 1 \
                 WHERE c_w_id = $2 AND c_d_id = $3 AND c_id = $4;",
                &[
                    total,
                    Value::Integer(home),
                    Value::Integer(district),
                    Value::Integer(customer_id),
                ],
            )?;
        }
        Ok(Outcome::Delivered { skipped })
    })
}

fn stock_level(
    session: &mut Session<'_>,
    rng: &mut Rng,
    home: i32,
    district: i32,
) -> Result<Outcome> {
    let threshold = rng.int(10, 20);
    sql::transaction(session, move |session| {
        let district_row = one_row(
            sql::rows(
                session,
                "SELECT d_next_o_id FROM district WHERE d_w_id = $1 AND d_id = $2;",
                &[Value::Integer(home), Value::Integer(district)],
            )?,
            "Stock-Level district",
        )?;
        let next_order = integer_at(&district_row, 0, "Stock-Level next order id")?;
        let first_order = (next_order - 20).max(1);
        let low_stock = one_row(
            sql::rows(
                session,
                "SELECT COUNT(DISTINCT ol.ol_i_id) FROM order_line AS ol JOIN stock AS s \
                 ON s.s_w_id = ol.ol_w_id AND s.s_i_id = ol.ol_i_id \
                 WHERE ol.ol_w_id = $1 AND ol.ol_d_id = $2 \
                 AND ol.ol_o_id >= $3 AND ol.ol_o_id < $4 AND s.s_quantity < $5;",
                &[
                    Value::Integer(home),
                    Value::Integer(district),
                    Value::Integer(first_order),
                    Value::Integer(next_order),
                    Value::Integer(threshold),
                ],
            )?,
            "Stock-Level count",
        )?;
        integer_at(&low_stock, 0, "Stock-Level count")?;
        Ok(Outcome::Committed)
    })
}

fn select_customer(
    session: &mut Session<'_>,
    warehouse: i32,
    district: i32,
    customer_id: Option<i32>,
    customer_last: Option<&str>,
    columns: &str,
    context: &str,
) -> Result<Vec<Value>> {
    if let Some(customer_id) = customer_id {
        return one_row(
            sql::rows(
                session,
                &format!(
                    "SELECT {columns} FROM customer \
                     WHERE c_w_id = $1 AND c_d_id = $2 AND c_id = $3;"
                ),
                &[Value::Integer(warehouse), Value::Integer(district), Value::Integer(customer_id)],
            )?,
            context,
        );
    }

    let customer_last =
        customer_last.ok_or_else(|| BenchError::new("missing customer selector"))?;
    let customers = sql::rows(
        session,
        &format!(
            "SELECT {columns} FROM customer \
             WHERE c_w_id = $1 AND c_d_id = $2 AND c_last = $3 \
             ORDER BY c_first, c_id;"
        ),
        &[
            Value::Integer(warehouse),
            Value::Integer(district),
            Value::String(customer_last.to_owned()),
        ],
    )?;
    if customers.is_empty() {
        return Err(BenchError::new(format!("missing {context} by last name")));
    }
    let median = (customers.len() - 1) / 2;
    customers
        .into_iter()
        .nth(median)
        .ok_or_else(|| BenchError::new(format!("missing median {context}")))
}

fn other_warehouse(rng: &mut Rng, warehouses: i32, home: i32) -> i32 {
    let candidate = rng.int(1, warehouses - 1);
    if candidate >= home { candidate + 1 } else { candidate }
}

fn district_column(district: i32) -> Result<&'static str> {
    match district {
        1 => Ok("s_dist_01"),
        2 => Ok("s_dist_02"),
        3 => Ok("s_dist_03"),
        4 => Ok("s_dist_04"),
        5 => Ok("s_dist_05"),
        6 => Ok("s_dist_06"),
        7 => Ok("s_dist_07"),
        8 => Ok("s_dist_08"),
        9 => Ok("s_dist_09"),
        10 => Ok("s_dist_10"),
        _ => Err(BenchError::new(format!("district {district} has no stock distribution column"))),
    }
}

fn one_row(mut rows: Vec<Vec<Value>>, context: &str) -> Result<Vec<Value>> {
    if rows.len() != 1 {
        return Err(BenchError::new(format!("expected one {context} row, got {}", rows.len())));
    }
    Ok(rows.remove(0))
}

fn expect_width(row: &[Value], width: usize, context: &str) -> Result<()> {
    if row.len() != width {
        return Err(BenchError::new(format!(
            "expected {width} {context} columns, got {}",
            row.len()
        )));
    }
    Ok(())
}

fn integer_at(row: &[Value], index: usize, context: &str) -> Result<i32> {
    match row.get(index) {
        Some(Value::Integer(value)) => Ok(*value),
        Some(value) => {
            Err(BenchError::new(format!("expected integer {context}, got {}", value.type_name())))
        }
        None => Err(BenchError::new(format!("missing {context}"))),
    }
}

fn decimal_at(row: &[Value], index: usize, context: &str) -> Result<Decimal> {
    match row.get(index) {
        Some(Value::Decimal(value)) => Ok(*value),
        Some(value) => {
            Err(BenchError::new(format!("expected decimal {context}, got {}", value.type_name())))
        }
        None => Err(BenchError::new(format!("missing {context}"))),
    }
}

fn decimal_value_at(row: &[Value], index: usize, context: &str) -> Result<Value> {
    decimal_at(row, index, context).map(Value::Decimal)
}

fn text_at<'a>(row: &'a [Value], index: usize, context: &str) -> Result<&'a str> {
    match row.get(index) {
        Some(Value::String(value) | Value::Char(value)) => Ok(value),
        Some(value) => {
            Err(BenchError::new(format!("expected text {context}, got {}", value.type_name())))
        }
        None => Err(BenchError::new(format!("missing {context}"))),
    }
}

fn text_value_at(row: &[Value], index: usize, context: &str) -> Result<Value> {
    match row.get(index) {
        Some(Value::String(value)) => Ok(Value::String(value.clone())),
        Some(Value::Char(value)) => Ok(Value::Char(value.clone())),
        Some(value) => {
            Err(BenchError::new(format!("expected text {context}, got {}", value.type_name())))
        }
        None => Err(BenchError::new(format!("missing {context}"))),
    }
}

fn truncate_chars(value: &str, limit: usize) -> String {
    value.chars().take(limit).collect()
}

fn decimal_error(error: impl std::fmt::Display) -> BenchError {
    BenchError::new(format!("TPC-C decimal computation failed: {error}"))
}

#[cfg(test)]
mod tests {
    use databas::relational::Database;

    use super::*;

    #[test]
    fn loaded_database_runs_every_profile_through_one_session() {
        let dir = tempfile::tempdir().unwrap();
        let database =
            futures::executor::block_on(Database::create(dir.path().join("workload.db"))).unwrap();
        let mut session = Session::new(&database);
        let scale = Scale {
            warehouses: 2,
            districts: 1,
            customers: 4,
            items: 20,
            initial_orders: 4,
            pending_orders: 2,
        };
        crate::load::load(&mut session, scale, &mut Rng(42)).unwrap();
        let mut rng = Rng(42);
        for kind in Kind::ALL {
            run(&mut session, &mut rng, scale, 1, 1, kind).unwrap();
        }
        futures::executor::block_on(session.close()).unwrap();
    }
}
