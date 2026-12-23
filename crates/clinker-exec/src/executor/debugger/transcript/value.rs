//! Stream typed values into the caller's buffer. Serializing a whole Value
//! would collect map entries and fold leap seconds into the next second.

use super::{Encoder, Error, take};
use chrono::{DateTime, Datelike, NaiveDate};
use clinker_record::Value;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

const MAX_DEPTH: usize = 64;

/// A prefix stream. Array counts precede values, map counts precede ordered
/// key/value pairs. Text borrows the record or the encoded transcript.
#[derive(Serialize, Deserialize, PartialEq)]
pub enum Atom<'a> {
    Null,
    Bool(bool),
    Integer(i64),
    /// IEEE 754 bits, including signed zero and NaN payloads.
    Float(u64),
    String(&'a str),
    /// Days from CE in chrono's proleptic Gregorian calendar.
    Date(i32),
    /// Unix seconds and nanoseconds within the second, including leap seconds.
    DateTime(i64, u32),
    /// Decimal's native serialized representation preserves scale.
    Decimal([u8; 16]),
    Array(usize),
    Map(usize),
    Key(&'a str),
}

pub(super) fn encode(out: &mut Encoder<'_>, value: &Value) -> Result<(), Error> {
    encode_at(out, value, 0)
}

fn encode_at(out: &mut Encoder<'_>, value: &Value, depth: usize) -> Result<(), Error> {
    let atom = match value {
        Value::Null => Atom::Null,
        Value::Bool(v) => Atom::Bool(*v),
        Value::Integer(v) => Atom::Integer(*v),
        Value::Float(v) => Atom::Float(v.to_bits()),
        Value::String(v) => Atom::String(v.as_str()),
        Value::Date(v) => Atom::Date(v.num_days_from_ce()),
        Value::DateTime(v) => {
            let utc = v.and_utc();
            Atom::DateTime(utc.timestamp(), utc.timestamp_subsec_nanos())
        }
        Value::Decimal(v) => Atom::Decimal(v.serialize()),
        Value::Array(_) | Value::Map(_) if depth >= MAX_DEPTH => return Err(Error::Depth),
        Value::Array(items) => {
            out.write(&Atom::Array(items.len()))?;
            for item in items.iter() {
                encode_at(out, item, depth + 1)?;
            }
            return Ok(());
        }
        Value::Map(entries) => {
            out.write(&Atom::Map(entries.len()))?;
            for (key, item) in entries.iter() {
                out.write(&Atom::Key(key.as_ref()))?;
                encode_at(out, item, depth + 1)?;
            }
            return Ok(());
        }
    };
    out.write(&atom)
}

pub(super) fn validate(bytes: &mut &[u8]) -> Result<usize, Error> {
    validate_at(bytes, 0)
}

fn validate_at(bytes: &mut &[u8], depth: usize) -> Result<usize, Error> {
    // Each counted token consumes at least one byte, so the total is
    // bounded by the frame, even for an invalid declared container length.
    let mut atoms = 1;
    let atom = take::<Atom<'_>>(bytes)?;
    match atom {
        Atom::Array(count) | Atom::Map(count) => {
            if depth >= MAX_DEPTH {
                return Err(Error::Depth);
            }
            for _ in 0..count {
                if matches!(atom, Atom::Map(_)) {
                    if !matches!(take::<Atom<'_>>(bytes)?, Atom::Key(_)) {
                        return Err(Error::Invalid);
                    }
                    atoms += 1;
                }
                atoms += validate_at(bytes, depth + 1)?;
            }
        }
        Atom::Key(_) => return Err(Error::Invalid),
        Atom::Date(days) => {
            NaiveDate::from_num_days_from_ce_opt(days).ok_or(Error::Invalid)?;
        }
        Atom::DateTime(seconds, nanos) => {
            DateTime::from_timestamp(seconds, nanos).ok_or(Error::Invalid)?;
        }
        Atom::Decimal(raw) if Decimal::deserialize(raw).serialize() != raw => {
            return Err(Error::Invalid);
        }
        _ => {}
    }
    Ok(atoms)
}

// Called only after validation and a whole-row count check. A container's
// declared length cannot exceed the number of validated atoms in that row.
pub(super) fn restore(atoms: &mut super::Atoms<'_>) -> Result<Value, Error> {
    use clinker_record::owned_storage::OwnedValues;
    Ok(match atoms.next().ok_or(Error::Invalid)? {
        Atom::Null => Value::Null,
        Atom::Bool(v) => Value::Bool(v),
        Atom::Integer(v) => Value::Integer(v),
        Atom::Float(bits) => Value::Float(f64::from_bits(bits)),
        Atom::String(v) => Value::string_unique(v),
        Atom::Date(days) => {
            Value::Date(NaiveDate::from_num_days_from_ce_opt(days).ok_or(Error::Invalid)?)
        }
        Atom::DateTime(seconds, nanos) => Value::DateTime(
            DateTime::from_timestamp(seconds, nanos)
                .ok_or(Error::Invalid)?
                .naive_utc(),
        ),
        Atom::Decimal(raw) => Value::Decimal(Decimal::deserialize(raw)),
        Atom::Array(count) => {
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(restore(atoms)?);
            }
            Value::Array(OwnedValues::from_vec(items))
        }
        Atom::Map(count) => {
            let mut pairs = Vec::with_capacity(count);
            for _ in 0..count {
                let Some(Atom::Key(key)) = atoms.next() else {
                    return Err(Error::Invalid);
                };
                pairs.push((key, restore(atoms)?));
            }
            let map = Value::map(pairs);
            if !matches!(&map,Value::Map(entries) if entries.len()==count) {
                return Err(Error::Invalid);
            }
            map
        }
        Atom::Key(_) => return Err(Error::Invalid),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_record::owned_storage::OwnedValues;

    #[test]
    fn nested_values_preserve_order_and_scalar_bits() -> Result<(), Error> {
        let date = NaiveDate::from_ymd_opt(2016, 12, 31).unwrap();
        let leap = date.and_hms_nano_opt(23, 59, 59, 1_123_456_789).unwrap();
        let decimal = Decimal::new(-120, 2);
        let nan = 0x7ff8_0000_0000_1234;
        let array = Value::Array(OwnedValues::from_vec(vec![
            Value::Null,
            Value::Bool(true),
            Value::Integer(i64::MIN),
            Value::Float(f64::from_bits(nan)),
            Value::Float(-0.0),
            Value::Decimal(decimal),
            Value::Date(date),
            Value::DateTime(leap),
        ]));
        let value = Value::map([("z", array), ("a", Value::String("ü".into()))]);
        let mut buf = [0; 256];
        let mut out = Encoder::new(&mut buf);
        encode(&mut out, &value)?;
        let len = out.len();
        encode(&mut out, &Value::Null)?;
        let total = out.len();
        let mut stream = &buf[..total];
        assert_eq!(validate(&mut stream)?, 13);
        assert_eq!(stream.len(), total - len);
        let mut bytes = &buf[..len];
        for expected in [
            Atom::Map(2),
            Atom::Key("z"),
            Atom::Array(8),
            Atom::Null,
            Atom::Bool(true),
            Atom::Integer(i64::MIN),
            Atom::Float(nan),
            Atom::Float((-0.0f64).to_bits()),
            Atom::Decimal(decimal.serialize()),
            Atom::Date(date.num_days_from_ce()),
            Atom::DateTime(1_483_228_799, 1_123_456_789),
            Atom::Key("a"),
            Atom::String("ü"),
        ] {
            assert!(take::<Atom<'_>>(&mut bytes)? == expected);
        }
        assert!(bytes.is_empty());
        Ok(())
    }

    #[test]
    fn invalid_payloads_and_incomplete_containers_fail() -> Result<(), Error> {
        for atoms in [
            &[Atom::Key("x")][..],
            &[Atom::Date(i32::MAX)],
            &[Atom::DateTime(0, 1_000_000_000)],
            &[Atom::Decimal([255; 16])],
            &[Atom::Map(1), Atom::Null, Atom::Null],
            &[Atom::Map(1), Atom::Key("x")],
            &[Atom::Array(2), Atom::Null],
        ] {
            let mut buf = [0; 64];
            let mut out = Encoder::new(&mut buf);
            for atom in atoms {
                out.write(atom)?;
            }
            let len = out.len();
            assert!(validate(&mut &buf[..len]).is_err());
        }
        Ok(())
    }

    #[test]
    fn both_directions_limit_container_depth() -> Result<(), Error> {
        let mut value = Value::Null;
        for _ in 0..MAX_DEPTH {
            value = Value::Array(OwnedValues::from_vec(vec![value]));
        }
        let mut buf = [0; 512];
        let mut out = Encoder::new(&mut buf);
        out.write(&Atom::Array(1))?;
        let start = out.len();
        encode(&mut out, &value)?;
        let len = out.len();
        validate(&mut &buf[start..len])?;
        assert!(matches!(validate(&mut &buf[..len]), Err(Error::Depth)));
        let too_deep = Value::map([("x", value)]);
        assert!(matches!(
            encode(&mut Encoder::new(&mut buf), &too_deep),
            Err(Error::Depth)
        ));
        Ok(())
    }
}
