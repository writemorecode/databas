use databas::{
    relational::{Decimal, Timestamp, Value},
    session::Session,
};

use crate::{
    BenchError, Result, Rng, Scale, last_name,
    sql::{execute, insert_batch, money},
};
use Value::{Char, Integer as Int, Null, String as Text};

const BATCH_ROWS: usize = 64;

struct Batch<const WIDTH: usize> {
    columns: &'static str,
    values: Vec<Value>,
}

impl<const WIDTH: usize> Batch<WIDTH> {
    fn new(columns: &'static str) -> Self {
        Self { columns, values: Vec::with_capacity(WIDTH * BATCH_ROWS) }
    }

    fn push(&mut self, session: &mut Session<'_>, row: [Value; WIDTH]) -> Result<()> {
        self.values.extend(row);
        if self.values.len() == WIDTH * BATCH_ROWS {
            self.flush(session)?;
        }
        Ok(())
    }

    fn flush(&mut self, session: &mut Session<'_>) -> Result<()> {
        insert_batch(session, self.columns, WIDTH, &self.values)?;
        self.values.clear();
        Ok(())
    }
}

pub fn load(session: &mut Session<'_>, scale: Scale, rng: &mut Rng) -> Result<()> {
    for statement in include_str!("schema.sql").trim().split_inclusive(';') {
        execute(session, statement, &[])?;
    }

    let timestamp = "2024-01-01 00:00:00"
        .parse::<Timestamp>()
        .map(Value::Timestamp)
        .map_err(|error| BenchError::new(format!("load timestamp: {error}")))?;
    load_items(session, scale.items, rng)?;
    for w in 1..=scale.warehouses {
        let [street1, street2, city, state, zip] = address(rng);
        insert_batch(
            session,
            "warehouse (w_id, w_name, w_street_1, w_street_2, w_city, w_state, w_zip, w_tax, w_ytd)",
            9,
            &[
                Int(w),
                text(rng, 6, 10),
                street1,
                street2,
                city,
                state,
                zip,
                rate(rng, 2_000)?,
                money(30_000_000)?,
            ],
        )?;
        load_stock(session, w, scale.items, rng)?;
        for d in 1..=scale.districts {
            let [street1, street2, city, state, zip] = address(rng);
            insert_batch(
                session,
                "district (d_w_id, d_id, d_name, d_street_1, d_street_2, d_city, d_state, d_zip, \
                 d_tax, d_ytd, d_next_o_id)",
                11,
                &[
                    Int(w),
                    Int(d),
                    text(rng, 6, 10),
                    street1,
                    street2,
                    city,
                    state,
                    zip,
                    rate(rng, 2_000)?,
                    money(3_000_000)?,
                    Int(scale.initial_orders + 1),
                ],
            )?;
            load_customers(session, w, d, scale.customers, rng, &timestamp)?;
            load_orders(session, w, d, &scale, rng, &timestamp)?;
        }
        eprintln!("Loaded warehouse {w}/{}", scale.warehouses);
    }
    Ok(())
}

fn load_items(session: &mut Session<'_>, count: i32, rng: &mut Rng) -> Result<()> {
    let mut batch = Batch::new("item (i_id, i_im_id, i_name, i_price, i_data)");
    for id in 1..=count {
        batch.push(
            session,
            [
                Int(id),
                Int(rng.int(1, 10_000)),
                text(rng, 14, 24),
                money(i64::from(rng.int(100, 10_000)))?,
                marked_data(rng),
            ],
        )?;
    }
    batch.flush(session)
}

fn load_stock(session: &mut Session<'_>, w: i32, count: i32, rng: &mut Rng) -> Result<()> {
    let mut batch = Batch::new(
        "stock (s_w_id, s_i_id, s_quantity, s_dist_01, s_dist_02, s_dist_03, s_dist_04, \
         s_dist_05, s_dist_06, s_dist_07, s_dist_08, s_dist_09, s_dist_10, s_ytd, \
         s_order_cnt, s_remote_cnt, s_data)",
    );
    for id in 1..=count {
        let [d1, d2, d3, d4, d5, d6, d7, d8, d9, d10] =
            std::array::from_fn(|_| Char(letters(rng, 24)));
        batch.push(
            session,
            [
                Int(w),
                Int(id),
                Int(rng.int(10, 100)),
                d1,
                d2,
                d3,
                d4,
                d5,
                d6,
                d7,
                d8,
                d9,
                d10,
                Int(0),
                Int(0),
                Int(0),
                marked_data(rng),
            ],
        )?;
    }
    batch.flush(session)
}

fn load_customers(
    session: &mut Session<'_>,
    w: i32,
    d: i32,
    count: i32,
    rng: &mut Rng,
    timestamp: &Value,
) -> Result<()> {
    let mut customers = Batch::new(
        "customer (c_w_id, c_d_id, c_id, c_first, c_middle, c_last, c_street_1, c_street_2, \
         c_city, c_state, c_zip, c_phone, c_since, c_credit, c_credit_lim, c_discount, \
         c_balance, c_ytd_payment, c_payment_cnt, c_delivery_cnt, c_data)",
    );
    for id in 1..=count {
        let name_number = if id <= 1_000 { id - 1 } else { rng.nurand(255, 0, 999) };
        let [street1, street2, city, state, zip] = address(rng);
        let credit = if rng.int(1, 10) == 1 { "BC" } else { "GC" };
        customers.push(
            session,
            [
                Int(w),
                Int(d),
                Int(id),
                text(rng, 8, 16),
                Char("OE".into()),
                Text(last_name(name_number)),
                street1,
                street2,
                city,
                state,
                zip,
                Char(digits(rng, 16)),
                timestamp.clone(),
                Char(credit.into()),
                money(5_000_000)?,
                rate(rng, 5_000)?,
                money(-1_000)?,
                money(1_000)?,
                Int(1),
                Int(0),
                text(rng, 300, 500),
            ],
        )?;
    }
    customers.flush(session)?;

    let mut history = Batch::new(
        "history (h_c_w_id, h_c_d_id, h_c_id, h_w_id, h_d_id, h_date, h_amount, h_data)",
    );
    for id in 1..=count {
        history.push(
            session,
            [
                Int(w),
                Int(d),
                Int(id),
                Int(w),
                Int(d),
                timestamp.clone(),
                money(1_000)?,
                text(rng, 12, 24),
            ],
        )?;
    }
    history.flush(session)
}

fn load_orders(
    session: &mut Session<'_>,
    w: i32,
    d: i32,
    scale: &Scale,
    rng: &mut Rng,
    timestamp: &Value,
) -> Result<()> {
    let mut orders = Batch::new(
        "orders (o_w_id, o_d_id, o_id, o_c_id, o_entry_d, o_carrier_id, o_ol_cnt, o_all_local)",
    );
    let mut pending = Batch::new("new_order (no_w_id, no_d_id, no_o_id)");
    let mut lines = Batch::new(
        "order_line (ol_w_id, ol_d_id, ol_o_id, ol_number, ol_i_id, ol_supply_w_id, \
         ol_delivery_d, ol_quantity, ol_amount, ol_dist_info)",
    );
    // Shuffle only this district's customer IDs so the usual 1:1 population
    // doesn't correlate customer ID with order age (or pending status).
    let mut customer_ids: Vec<_> = (1..=scale.customers).collect();
    for i in (1..scale.customers).rev() {
        customer_ids.swap(index(i)?, index(rng.int(0, i))?);
    }
    let last_delivered = scale.initial_orders - scale.pending_orders;
    let mut children = Vec::with_capacity(BATCH_ROWS);
    for id in 1..=scale.initial_orders {
        let count = rng.int(5, 15);
        let c = customer_ids[index((id - 1) % scale.customers)?];
        let carrier = if id <= last_delivered { Int(rng.int(1, 10)) } else { Null };
        orders.push(
            session,
            [Int(w), Int(d), Int(id), Int(c), timestamp.clone(), carrier, Int(count), Int(1)],
        )?;
        children.push((id, count));
        if children.len() == BATCH_ROWS || id == scale.initial_orders {
            // Commit the parent batch before inserting any of its children.
            orders.flush(session)?;
            for (id, count) in children.drain(..) {
                let delivered = id <= last_delivered;
                if !delivered {
                    pending.push(session, [Int(w), Int(d), Int(id)])?;
                }
                let delivery = if delivered { timestamp.clone() } else { Null };
                for number in 1..=count {
                    let item = rng.int(1, scale.items);
                    let cents = if delivered { 0 } else { rng.int(1, 999_999) };
                    lines.push(
                        session,
                        [
                            Int(w),
                            Int(d),
                            Int(id),
                            Int(number),
                            Int(item),
                            Int(w),
                            delivery.clone(),
                            Int(5),
                            money(i64::from(cents))?,
                            Char(letters(rng, 24)),
                        ],
                    )?;
                }
            }
        }
    }
    pending.flush(session)?;
    lines.flush(session)
}

fn index(value: i32) -> Result<usize> {
    usize::try_from(value).map_err(|error| BenchError::new(format!("load customer index: {error}")))
}

fn rate(rng: &mut Rng, max: i32) -> Result<Value> {
    Decimal::new(i64::from(rng.int(0, max)), 4)
        .map(Value::Decimal)
        .map_err(|error| BenchError::new(format!("load decimal rate: {error}")))
}

fn address(rng: &mut Rng) -> [Value; 5] {
    [
        text(rng, 10, 20),
        text(rng, 10, 20),
        text(rng, 10, 20),
        Char(letters(rng, 2)),
        Char(format!("{}11111", digits(rng, 4))),
    ]
}

fn text(rng: &mut Rng, min: i32, max: i32) -> Value {
    let len = rng.int(min, max);
    Text(letters(rng, len))
}

fn letters(rng: &mut Rng, len: i32) -> String {
    (0..len).map(|_| char::from(b'A' + small_random(rng, 25))).collect()
}

fn digits(rng: &mut Rng, len: i32) -> String {
    (0..len).map(|_| char::from(b'0' + small_random(rng, 9))).collect()
}

fn small_random(rng: &mut Rng, max: u8) -> u8 {
    // The inclusive RNG range is always representable as a u8.
    u8::try_from(rng.int(0, i32::from(max))).unwrap_or_default()
}

fn marked_data(rng: &mut Rng) -> Value {
    let len = 26 + small_random(rng, 24);
    let mut data = letters(rng, i32::from(len));
    if rng.int(1, 10) == 1 {
        let start = usize::from(small_random(rng, len - 8));
        data.replace_range(start..start + 8, "ORIGINAL");
    }
    Text(data)
}
