use std::str::Chars;

use databas::relational::Value;

pub(super) fn parse(text: &str) -> Result<Value, &'static str> {
    match text {
        "null" => Ok(Value::Null),
        "true" => Ok(Value::Boolean(true)),
        "false" => Ok(Value::Boolean(false)),
        _ => {
            if let Some(text) = text.strip_prefix('"') {
                return parse_string(text).map(Value::String);
            }
            if let Some(text) = text.strip_prefix("CHAR ") {
                return parse_string(text.strip_prefix('"').ok_or("expected double-quoted CHAR")?)
                    .map(Value::Char);
            }
            if let Some(text) = text.strip_prefix("TIMESTAMP ") {
                let text = text
                    .strip_prefix('\'')
                    .and_then(|text| text.strip_suffix('\''))
                    .ok_or("expected single-quoted TIMESTAMP")?;
                return text.parse().map(Value::Timestamp).map_err(|_error| "invalid TIMESTAMP");
            }
            if !text.starts_with(|ch: char| ch.is_ascii_digit() || matches!(ch, '+' | '-' | '.')) {
                return Err("expected null, true, false, a number, TEXT, CHAR, or TIMESTAMP");
            }
            if let Some(digits) = text.strip_suffix('d') {
                return digits
                    .parse()
                    .map(Value::Decimal)
                    .map_err(|_error| "invalid DECIMAL before 'd'");
            }
            if let Some(digits) = text.strip_suffix('u') {
                return digits
                    .parse()
                    .map(Value::UnsignedInteger)
                    .map_err(|_error| "expected a decimal u64 before 'u'");
            }
            if text.contains(['.', 'e', 'E']) {
                return text
                    .parse::<f32>()
                    .ok()
                    .filter(|value| value.is_finite())
                    .map(Value::Float)
                    .ok_or("expected a finite f32 with a decimal point or exponent");
            }
            text.parse().map(Value::Integer).map_err(|_error| "expected a decimal i32")
        }
    }
}

fn parse_string(text: &str) -> Result<String, &'static str> {
    let mut chars = text.chars();
    let mut decoded = String::new();
    while let Some(ch) = chars.next() {
        decoded.push(match ch {
            '"' if chars.as_str().is_empty() => return Ok(decoded),
            '"' => return Err("unexpected text after closing quote"),
            '\\' => match chars.next() {
                Some(ch @ ('"' | '\'' | '\\')) => ch,
                Some('0') => '\0',
                Some('n') => '\n',
                Some('r') => '\r',
                Some('t') => '\t',
                Some('x') => parse_ascii_escape(&mut chars)?,
                Some('u') => parse_unicode_escape(&mut chars)?,
                Some(_) => return Err("unknown string escape"),
                None => return Err("incomplete string escape"),
            },
            ch => ch,
        });
    }
    Err("missing closing quote")
}

fn parse_ascii_escape(chars: &mut Chars<'_>) -> Result<char, &'static str> {
    let mut code = 0;
    for _ in 0..2 {
        let digit = chars
            .next()
            .and_then(|ch| ch.to_digit(16))
            .ok_or("expected two hex digits after '\\x'")?;
        code = code * 16 + digit;
    }
    char::from_u32(code).filter(char::is_ascii).ok_or("'\\x' escape must be ASCII")
}

fn parse_unicode_escape(chars: &mut Chars<'_>) -> Result<char, &'static str> {
    const INVALID: &str = "expected one to six hex digits in '\\u{...}'";
    if chars.next() != Some('{') {
        return Err(INVALID);
    }
    let mut code = 0;
    let mut digits = 0;
    for ch in chars {
        match ch {
            '}' if digits > 0 => {
                return char::from_u32(code).ok_or("Unicode escape is not a scalar value");
            }
            '_' if digits > 0 => continue,
            _ if digits < 6 => {
                code = code * 16 + ch.to_digit(16).ok_or(INVALID)?;
                digits += 1;
            }
            _ => return Err(INVALID),
        }
    }
    Err(INVALID)
}
