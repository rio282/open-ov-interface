//! Query parameters with the validation rules and messages of the Python API.

use std::{collections::HashMap, ops::RangeInclusive};

use serde_json::json;

use super::error::{ApiError, InvalidParam};

/// Collects all problems, so a client sees every invalid parameter at once.
/// Accessors return a placeholder after a problem; [`Params::finish`] must be
/// called before the values are used.
pub struct Params {
    values: HashMap<String, String>,
    errors: Vec<InvalidParam>,
}

impl Params {
    /// When a parameter is repeated, the last value counts.
    pub fn parse(query: Option<&str>) -> Self {
        Self {
            values: form_urlencoded::parse(query.unwrap_or_default().as_bytes())
                .into_owned()
                .collect(),
            errors: Vec::new(),
        }
    }

    pub fn optional(&mut self, name: &str) -> Option<String> {
        self.values.remove(name)
    }

    /// A required value of at least one character.
    pub fn required(&mut self, name: &'static str) -> String {
        match self.values.remove(name) {
            Some(value) if value.is_empty() => {
                let message = "String should have at least 1 character".into();
                self.reject(
                    name,
                    "string_too_short",
                    message,
                    Some(value),
                    Some(json!({"min_length": 1})),
                );
            }
            Some(value) => return value,
            None => self.missing(name),
        }
        String::new()
    }

    pub fn text(&mut self, name: &'static str, max_length: usize) -> String {
        let value = self.values.remove(name).unwrap_or_default();
        if value.chars().count() > max_length {
            let message = format!("String should have at most {max_length} characters");
            let context = json!({ "max_length": max_length });
            self.reject(name, "string_too_long", message, Some(value), Some(context));
            return String::new();
        }
        value
    }

    pub fn integer(&mut self, name: &'static str) -> Option<i64> {
        let value = self.values.remove(name)?;
        let number = parse_integer(&value);
        if number.is_none() {
            let message = "Input should be a valid integer, unable to parse string as an integer";
            self.reject(name, "int_parsing", message.into(), Some(value), None);
        }
        number
    }

    pub fn required_integer(&mut self, name: &'static str) -> i64 {
        if !self.values.contains_key(name) {
            self.missing(name);
        }
        self.integer(name).unwrap_or_default()
    }

    pub fn integer_in(
        &mut self,
        name: &'static str,
        range: RangeInclusive<i64>,
        default: i64,
    ) -> i64 {
        let input = self.values.get(name).cloned();
        let Some(number) = self.integer(name) else {
            return default;
        };
        let (min, max) = range.into_inner();
        if number < min {
            let message = format!("Input should be greater than or equal to {min}");
            self.reject(
                name,
                "greater_than_equal",
                message,
                input,
                Some(json!({ "ge": min })),
            );
        } else if number > max {
            let message = format!("Input should be less than or equal to {max}");
            self.reject(
                name,
                "less_than_equal",
                message,
                input,
                Some(json!({ "le": max })),
            );
        }
        number
    }

    pub fn finish(self) -> Result<(), ApiError> {
        if self.errors.is_empty() {
            Ok(())
        } else {
            Err(ApiError::Invalid(self.errors))
        }
    }

    fn missing(&mut self, name: &'static str) {
        self.reject(name, "missing", "Field required".into(), None, None);
    }

    fn reject(
        &mut self,
        name: &'static str,
        kind: &'static str,
        msg: String,
        input: Option<String>,
        ctx: Option<serde_json::Value>,
    ) {
        self.errors.push(InvalidParam {
            kind,
            loc: ["query", name],
            msg,
            input,
            ctx,
        });
    }
}

/// Accepts what FastAPI accepts: surrounding spaces, a sign, `1_000` and `2.0`.
/// Values beyond 64 bits are clamped; no timestamp or limit comes near that.
fn parse_integer(text: &str) -> Option<i64> {
    let text = text.trim();
    let whole = match text.split_once('.') {
        Some((whole, zeros)) if !zeros.is_empty() && zeros.bytes().all(|b| b == b'0') => whole,
        Some(_) => return None,
        None => text,
    };
    let (negative, digits) = match whole.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, whole.strip_prefix('+').unwrap_or(whole)),
    };
    let well_formed = digits
        .split('_')
        .all(|group| !group.is_empty() && group.bytes().all(|b| b.is_ascii_digit()));
    if !well_formed {
        return None;
    }
    let magnitude = digits
        .bytes()
        .filter(u8::is_ascii_digit)
        .fold(0i64, |sum, b| {
            sum.saturating_mul(10).saturating_add(i64::from(b - b'0'))
        });
    Some(if negative { -magnitude } else { magnitude })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers() {
        for (text, expected) in [
            ("12", Some(12)),
            (" -4 ", Some(-4)),
            ("+3", Some(3)),
            ("007", Some(7)),
            ("1_000", Some(1000)),
            ("2.00", Some(2)),
            ("99999999999999999999", Some(i64::MAX)),
            ("", None),
            ("1.5", None),
            ("1.", None),
            ("1__0", None),
            ("--1", None),
            ("0x10", None),
        ] {
            assert_eq!(parse_integer(text), expected, "{text:?}");
        }
    }

    #[test]
    fn all_problems_are_reported_in_order() {
        let mut params = Params::parse(Some("limit=0&before=x"));
        params.required("stop_id");
        params.integer_in("limit", 1..=100, 12);
        params.integer("before");
        let Err(ApiError::Invalid(errors)) = params.finish() else {
            panic!("expected validation errors");
        };
        let kinds: Vec<_> = errors.iter().map(|e| (e.loc[1], e.kind)).collect();
        assert_eq!(
            kinds,
            [
                ("stop_id", "missing"),
                ("limit", "greater_than_equal"),
                ("before", "int_parsing")
            ]
        );
    }
}
