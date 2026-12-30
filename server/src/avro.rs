//! JSON to Avro, for publishing.
//!
//! The library's own conversion is made for reading: it skips unknown fields, replaces an unknown enum value by the
//! default, and takes the text of a decimal for its bytes. A message cannot be taken back, so here all of that is refused
//! or converted properly.

use anyhow::{bail, ensure, Context, Result};
use apache_avro::schema::{DecimalSchema, NamesRef, NamespaceRef, RecordSchema, ResolvedSchema, Schema, UnionSchema};
use apache_avro::types::Value as Avro;
use apache_avro::Decimal;
use serde_json::Value;

pub fn from_json(json: &Value, schema: &Schema) -> Result<Avro> {
    let resolved = ResolvedSchema::new(schema)?;
    Writer { names: resolved.get_names(), default: false }.value(json, schema, None)
}

struct Writer<'a> {
    names: &'a NamesRef<'a>,
    /// The JSON is a default from the schema. There, bytes are written as text with one character for each.
    default: bool,
}

impl Writer<'_> {
    fn value(&self, json: &Value, schema: &Schema, namespace: NamespaceRef) -> Result<Avro> {
        Ok(match (schema, json) {
            (Schema::Ref { name }, _) => {
                let name = name.fully_qualified_name(namespace);
                let found = self.names.get(&*name).with_context(|| format!("the schema has no type {name}"))?;
                self.value(json, found, name.namespace())?
            }
            (Schema::Union(union), _) => self.union(json, union, namespace)?,
            (Schema::Record(record), Value::Object(fields)) => self.record(fields, record, namespace)?,
            (Schema::Record(_), _) => bail!("expected an object, not {json}"),
            (Schema::Array(array), Value::Array(items)) => {
                let item = |(i, v)| self.value(v, &array.items, namespace).with_context(|| format!("item {}", i + 1));
                Avro::Array(items.iter().enumerate().map(item).collect::<Result<_>>()?)
            }
            (Schema::Array(_), _) => bail!("expected a list, not {json}"),
            (Schema::Map(map), Value::Object(entries)) => {
                let entry = |(k, v): (&String, &Value)| Ok((k.clone(), self.value(v, &map.types, namespace).with_context(|| format!("entry {k}"))?));
                Avro::Map(entries.iter().map(entry).collect::<Result<_>>()?)
            }
            (Schema::Map(_), _) => bail!("expected an object, not {json}"),
            (Schema::Enum(kind), _) => {
                let position = json.as_str().and_then(|s| kind.symbols.iter().position(|x| x == s));
                let position = position.with_context(|| format!("{json} is not one of {}", kind.symbols.join(", ")))?;
                Avro::Enum(position as u32, kind.symbols[position].clone())
            }
            (Schema::Bytes | Schema::Decimal(_), Value::String(s)) if self.default => {
                let bytes = s.chars().map(|c| u8::try_from(u32::from(c))).collect::<Result<Vec<_>, _>>().context("the schema's default is not made of bytes")?;
                if matches!(schema, Schema::Bytes) { Avro::Bytes(bytes) } else { Avro::Decimal(Decimal::new(bytes)?) }
            }
            (Schema::Decimal(kind), _) => Avro::Decimal(decimal(json, kind)?),
            _ => Avro::try_from(json.clone())?.resolve(schema)?,
        })
    }

    fn record(&self, given: &serde_json::Map<String, Value>, record: &RecordSchema, namespace: NamespaceRef) -> Result<Avro> {
        if let Some(name) = given.keys().find(|k| !record.fields.iter().any(|f| f.name == **k)) {
            bail!("the schema has no field {name}");
        }
        let full = record.name.fully_qualified_name(namespace);
        let field = |f: &apache_avro::schema::RecordField| {
            let value = match (given.get(&f.name), &f.default) {
                (Some(v), _) => self.value(v, &f.schema, full.namespace()),
                (None, Some(d)) => Writer { names: self.names, default: true }.value(d, &f.schema, full.namespace()),
                (None, None) => bail!("the field {} is missing", f.name),
            };
            Ok((f.name.clone(), value.with_context(|| format!("field {}", f.name))?))
        };
        Ok(Avro::Record(record.fields.iter().map(field).collect::<Result<_>>()?))
    }

    /// The first type that takes the value. The type JSON itself would choose goes first, so that text stays text.
    fn union(&self, json: &Value, union: &UnionSchema, namespace: NamespaceRef) -> Result<Avro> {
        let natural = |s: &Schema| match json {
            Value::String(_) => matches!(s, Schema::String),
            Value::Number(n) if n.is_f64() => matches!(s, Schema::Double),
            Value::Number(_) => matches!(s, Schema::Int | Schema::Long),
            _ => false,
        };
        let mut order: Vec<_> = union.variants().iter().enumerate().collect();
        order.sort_by_key(|(_, s)| !natural(s));
        let mut problems = Vec::new();
        for (i, s) in order {
            match self.value(json, s, namespace) {
                Ok(v) => return Ok(Avro::Union(i as u32, Box::new(v))),
                Err(e) if !matches!(s, Schema::Null) => problems.push(e),
                Err(_) => {}
            }
        }
        match problems.pop() {
            // "Or null" needs no mention.
            Some(only) if problems.is_empty() => Err(only),
            _ => bail!("{json} fits none of the types the schema allows here"),
        }
    }
}

/// A decimal is stored as a whole number, and the schema says how many of its digits follow the point.
fn decimal(json: &Value, kind: &DecimalSchema) -> Result<Decimal> {
    let text = match json {
        Value::String(s) => s.clone(),
        Value::Number(n) if !n.is_f64() => n.to_string(),
        // JSON numbers with a point are read as binary fractions, which could change the last digits.
        Value::Number(_) => bail!("write this decimal as text, in quotes: \"{json}\""),
        _ => bail!("expected a decimal such as \"12.34\", not {json}"),
    };
    let (minus, digits) = text.strip_prefix('-').map_or((false, &text[..]), |rest| (true, rest));
    let (whole, part) = digits.split_once('.').unwrap_or((digits, ""));
    ensure!(!(whole.is_empty() && part.is_empty()) && (whole.to_owned() + part).bytes().all(|b| b.is_ascii_digit()), "\"{text}\" is not a decimal such as \"12.34\"");
    let part = part.trim_end_matches('0');
    ensure!(part.len() <= kind.scale, "\"{text}\" has more than the {} digits after the point that the schema allows", kind.scale);
    let all = format!("{whole}{part:0<width$}", width = kind.scale);
    let all = all.trim_start_matches('0');
    ensure!(all.len() <= kind.precision.get(), "\"{text}\" has more than the {} digits that the schema allows", kind.precision);
    let number: i128 = if all.is_empty() { 0 } else { all.parse().context("decimals of more than 38 digits are not supported")? };
    let bytes = if minus { -number } else { number }.to_be_bytes();
    // As short as possible while the first bit still tells the sign.
    let spare = bytes.windows(2).take_while(|w| (w[0] == 0 && w[1] < 0x80) || (w[0] == 0xff && w[1] >= 0x80)).count();
    Ok(Decimal::new(&bytes[spare..])?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::{reader::datum::GenericDatumReader, writer::datum::GenericDatumWriter};
    use serde_json::json;

    /// Writes and reads a record with one field, and returns the bytes and the value read back.
    fn field(kind: Value, value: Value) -> Result<(Vec<u8>, Value)> {
        written(json!([{ "name": "v", "type": kind }]), json!({ "v": value })).map(|(b, v)| (b, v["v"].clone()))
    }

    fn written(fields: Value, message: Value) -> Result<(Vec<u8>, Value)> {
        let schema = Schema::parse(json!({ "type": "record", "name": "R", "namespace": "a.b", "fields": fields }))?;
        let mut out = Vec::new();
        GenericDatumWriter::builder(&schema).build()?.write_value(&mut out, from_json(&message, &schema)?)?;
        let back = GenericDatumReader::builder(&schema).build()?.read_value(&mut &out[..])?;
        Ok((out, back.try_into()?))
    }

    fn refused(result: Result<(Vec<u8>, Value)>) -> String {
        format!("{:#}", result.expect_err("should be refused"))
    }

    #[test]
    fn decimals_keep_their_amount() {
        let kind = json!({ "type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2 });
        // The first byte is the length, doubled.
        for (text, bytes) in [
            (json!("12.34"), &[4, 0x04, 0xd2][..]),
            (json!("-12.34"), &[4, 0xfb, 0x2e]),
            (json!("1.28"), &[4, 0x00, 0x80]),
            (json!("-1.28"), &[2, 0x80]),
            (json!("12.3400"), &[4, 0x04, 0xd2]),
            (json!(".5"), &[2, 50]),
            (json!(3), &[4, 0x01, 0x2c]),
            (json!("0"), &[2, 0]),
            (json!("-0.01"), &[2, 0xff]),
        ] {
            assert_eq!(field(kind.clone(), text.clone()).unwrap().0, bytes, "{text}");
        }
        for wrong in [json!("12.345"), json!("12345678.00"), json!("abc"), json!(""), json!("."), json!("1e3"), json!("--1"), json!(12.34), json!([4, 210])] {
            refused(field(kind.clone(), wrong));
        }
        assert_eq!(field(json!(["null", kind]), json!("12.34")).unwrap().0, [2, 4, 0x04, 0xd2]);
        let fixed = json!({ "type": "fixed", "name": "F", "size": 4, "logicalType": "decimal", "precision": 9, "scale": 2 });
        assert_eq!(field(fixed, json!("-12.34")).unwrap().0, [0xff, 0xff, 0xfb, 0x2e]);
        let large = json!({ "type": "bytes", "logicalType": "decimal", "precision": 38, "scale": 0 });
        assert_eq!(field(large, json!("9".repeat(38))).unwrap().0.len(), 17);
    }

    #[test]
    fn unknown_fields_are_refused_at_every_level() {
        let fields = json!([
            { "name": "id", "type": "long" },
            { "name": "referrer", "type": ["null", "string"], "default": null },
            { "name": "inner", "type": ["null", { "type": "record", "name": "I", "fields": [{ "name": "n", "type": "int", "default": 7 }] }], "default": null },
        ]);
        assert_eq!(refused(written(fields.clone(), json!({ "id": 1, "referer": "x" }))), "the schema has no field referer");
        assert_eq!(refused(written(fields.clone(), json!({ "id": 1, "inner": { "m": 1 } }))), "field inner: the schema has no field m");
        assert_eq!(refused(written(fields.clone(), json!({ "referrer": "x" }))), "the field id is missing");
        let (_, back) = written(fields, json!({ "id": 1, "inner": {} })).unwrap();
        assert_eq!(back, json!({ "id": 1, "referrer": null, "inner": { "n": 7 } }));
    }

    #[test]
    fn a_wrong_enum_value_is_not_replaced_by_the_default() {
        let kind = json!({ "type": "enum", "name": "E", "symbols": ["UNKNOWN", "PAID"], "default": "UNKNOWN" });
        assert_eq!(refused(field(kind.clone(), json!("PAYED"))), "field v: \"PAYED\" is not one of UNKNOWN, PAID");
        assert_eq!(field(kind.clone(), json!("PAID")).unwrap().1, "PAID");
        assert_eq!(field(json!(["null", kind]), json!("PAID")).unwrap().1, "PAID");
    }

    #[test]
    fn unions_take_the_type_that_fits() {
        for (kind, value, index) in [
            (json!(["null", "long"]), json!(5), 1),
            (json!(["double", "long"]), json!(5), 1),
            (json!(["null", "double"]), json!(5), 1),
            (json!(["bytes", "string"]), json!("x"), 1),
            (json!(["null", { "type": "long", "logicalType": "timestamp-millis" }]), json!(1000), 1),
            (json!(["null", { "type": "array", "items": "long" }]), json!([1, 2]), 1),
            (json!(["null", { "type": "map", "values": ["null", "string"] }]), json!({ "a": null }), 1),
            (json!(["int", "long"]), json!(5_000_000_000i64), 1),
            (json!(["null", "string"]), Value::Null, 0),
        ] {
            let (bytes, back) = field(kind.clone(), value.clone()).unwrap();
            assert_eq!(bytes[0], index * 2, "{kind} {value}");
            assert!(back == value || back.as_f64() == value.as_f64(), "{back} {value}");
        }
        refused(field(json!(["null", "string"]), json!(5)));
    }

    #[test]
    fn a_type_can_be_used_twice() {
        let fields = json!([
            { "name": "from", "type": { "type": "record", "name": "Place", "fields": [{ "name": "city", "type": "string" }] } },
            { "name": "to", "type": "Place" },
            { "name": "via", "type": { "type": "array", "items": "a.b.Place" }, "default": [] },
            { "name": "raw", "type": "bytes", "default": "\u{ff}" },
        ]);
        let (_, back) = written(fields.clone(), json!({ "from": { "city": "A" }, "to": { "city": "B" } })).unwrap();
        assert_eq!(back, json!({ "from": { "city": "A" }, "to": { "city": "B" }, "via": [], "raw": [255] }));
        assert_eq!(refused(written(fields, json!({ "from": { "city": "A" }, "to": { "town": "B" } }))), "field to: the schema has no field town");
    }
}
