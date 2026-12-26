//! The part of JSON Schema that says what a record looks like. A keyword
//! outside it is refused when the workload starts, never passed over: a
//! check that silently does less than it was asked to is worse than none.

use std::collections::BTreeMap;

use stream_kit::Value;

/// One schema, read once.
pub struct Shape {
    /// `false`: nothing fits.
    never: bool,
    types: Option<Vec<Type>>,
    one_of: Option<Vec<Value>>,
    least: Option<Bound>,
    most: Option<Bound>,
    /// How many characters, elements and fields.
    lengths: [Range; 3],
    required: Vec<String>,
    fields: BTreeMap<String, Shape>,
    other_fields: Option<Box<Shape>>,
    items: Option<Box<Shape>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Type {
    Null,
    Boolean,
    Integer,
    Number,
    String,
    Array,
    Object,
}

const TYPES: [(&str, Type); 7] = [
    ("null", Type::Null),
    ("boolean", Type::Boolean),
    ("integer", Type::Integer),
    ("number", Type::Number),
    ("string", Type::String),
    ("array", Type::Array),
    ("object", Type::Object),
];

impl Type {
    fn fits(self, value: &Value) -> bool {
        match self {
            Type::Null => value.is_null(),
            Type::Boolean => value.is_boolean(),
            // 3.0 is a whole number in JSON Schema.
            Type::Integer => value.as_f64().is_some_and(|n| n.fract() == 0.0),
            Type::Number => value.is_number(),
            Type::String => value.is_string(),
            Type::Array => value.is_array(),
            Type::Object => value.is_object(),
        }
    }

    fn name(self) -> &'static str {
        TYPES
            .iter()
            .find(|(_, kind)| *kind == self)
            .map_or("", |(name, _)| name)
    }
}

struct Bound {
    limit: f64,
    /// Whether the limit itself is outside.
    outside: bool,
}

#[derive(Clone, Copy, Default)]
struct Range {
    least: Option<u64>,
    most: Option<u64>,
}

/// What each of [`Shape::lengths`] counts.
const COUNTED: [&str; 3] = ["characters", "elements", "fields"];

impl Shape {
    pub fn read(text: &str) -> Result<Shape, String> {
        let schema: Value = stream_kit::parse(text.as_bytes()).map_err(|(_, why)| why)?;
        Shape::of(&schema, "")
    }

    fn anything() -> Shape {
        Shape {
            never: false,
            types: None,
            one_of: None,
            least: None,
            most: None,
            lengths: Default::default(),
            required: Vec::new(),
            fields: BTreeMap::new(),
            other_fields: None,
            items: None,
        }
    }

    fn of(schema: &Value, place: &str) -> Result<Shape, String> {
        let mut shape = Shape::anything();
        let keywords = match schema {
            Value::Bool(allowed) => {
                shape.never = !allowed;
                return Ok(shape);
            }
            Value::Object(keywords) => keywords,
            _ => return Err(format!("{} is not a schema", named(place))),
        };
        for (keyword, value) in keywords {
            let at = format!("{place}/{keyword}");
            let wrong = |what: &str| format!("{at} is {what}");
            let count = || value.as_u64().ok_or_else(|| wrong("a whole number"));
            let bound = |outside| {
                value
                    .as_f64()
                    .map(|limit| Bound { limit, outside })
                    .ok_or_else(|| wrong("a number"))
            };
            match keyword.as_str() {
                "type" => shape.types = Some(types(value).ok_or_else(|| wrong("a JSON type"))?),
                "enum" => {
                    let listed = value.as_array().ok_or_else(|| wrong("a list"))?;
                    shape.one_of(listed.clone(), &at)?;
                }
                "const" => shape.one_of(vec![value.clone()], &at)?,
                "minimum" => tighten(&mut shape.least, bound(false)?, f64::gt),
                "exclusiveMinimum" => tighten(&mut shape.least, bound(true)?, f64::gt),
                "maximum" => tighten(&mut shape.most, bound(false)?, f64::lt),
                "exclusiveMaximum" => tighten(&mut shape.most, bound(true)?, f64::lt),
                "minLength" => shape.lengths[0].least = Some(count()?),
                "maxLength" => shape.lengths[0].most = Some(count()?),
                "minItems" => shape.lengths[1].least = Some(count()?),
                "maxItems" => shape.lengths[1].most = Some(count()?),
                "minProperties" => shape.lengths[2].least = Some(count()?),
                "maxProperties" => shape.lengths[2].most = Some(count()?),
                "required" => {
                    let names = value.as_array().and_then(|listed| {
                        let names = listed.iter().map(|name| name.as_str().map(str::to_owned));
                        names.collect::<Option<Vec<String>>>()
                    });
                    shape.required = names.ok_or_else(|| wrong("a list of names"))?;
                }
                "properties" => {
                    let fields = value.as_object().ok_or_else(|| wrong("an object"))?;
                    for (name, schema) in fields {
                        let field = Shape::of(schema, &format!("{at}/{name}"))?;
                        shape.fields.insert(name.clone(), field);
                    }
                }
                "additionalProperties" => {
                    shape.other_fields = Some(Box::new(Shape::of(value, &at)?));
                }
                "items" => shape.items = Some(Box::new(Shape::of(value, &at)?)),
                // These say something to people and check nothing.
                "$schema" | "$id" | "$comment" | "title" | "description" | "default"
                | "examples" | "deprecated" | "readOnly" | "writeOnly" => {}
                _ => return Err(format!("{at} is not a keyword this workload checks")),
            }
        }
        Ok(shape)
    }

    fn one_of(&mut self, listed: Vec<Value>, at: &str) -> Result<(), String> {
        match self.one_of.replace(listed) {
            Some(_) => Err(format!("{at} comes beside another: set enum or const")),
            None => Ok(()),
        }
    }

    /// Says where `value` first differs, and how. The reason names fields and
    /// what was wanted, never what the record holds: rejections are read by
    /// more people than the input is.
    pub fn check(&self, value: &Value) -> Result<(), String> {
        self.at(value, &mut Vec::new())
    }

    fn at<'a>(&'a self, value: &'a Value, place: &mut Vec<String>) -> Result<(), String> {
        let wrong = |place: &[String], what: String| {
            // A field's name is the record's own, and may be as long as it is.
            let place = place.iter().map(|part| format!("/{part}"));
            let place: String = place.collect::<String>().chars().take(256).collect();
            Err(format!("{} {what}", named(&place)))
        };
        if self.never {
            return wrong(place, "is not allowed".to_owned());
        }
        if let Some(types) = &self.types
            && !types.iter().any(|kind| kind.fits(value))
        {
            let names: Vec<&str> = types.iter().map(|kind| kind.name()).collect();
            return wrong(place, format!("is not of type {}", names.join(" or ")));
        }
        if let Some(listed) = &self.one_of
            && !listed.iter().any(|one| same(one, value))
        {
            return wrong(place, "is not one of the values allowed".to_owned());
        }
        if let Some(number) = value.as_f64() {
            if let Some(Bound { limit, outside }) = self.least
                && (number < limit || outside && number == limit)
            {
                let than = if outside { "not above" } else { "below" };
                return wrong(place, format!("is {than} {limit}"));
            }
            if let Some(Bound { limit, outside }) = self.most
                && (number > limit || outside && number == limit)
            {
                let than = if outside { "not below" } else { "above" };
                return wrong(place, format!("is {than} {limit}"));
            }
        }
        let counted = match value {
            Value::String(text) => Some((0, text.chars().count())),
            Value::Array(list) => Some((1, list.len())),
            Value::Object(fields) => Some((2, fields.len())),
            _ => None,
        };
        if let Some((what, count)) = counted {
            let Range { least, most } = self.lengths[what];
            if let Some(least) = least.filter(|least| (count as u64) < *least) {
                return wrong(place, format!("has under {least} {}", COUNTED[what]));
            }
            if let Some(most) = most.filter(|most| (count as u64) > *most) {
                return wrong(place, format!("has over {most} {}", COUNTED[what]));
            }
        }
        if let Value::Object(fields) = value {
            if let Some(name) = self
                .required
                .iter()
                .find(|name| !fields.contains_key(*name))
            {
                return wrong(place, format!("has no {name:?}"));
            }
            for (name, value) in fields {
                let shape = self.fields.get(name).or(self.other_fields.as_deref());
                if let Some(shape) = shape {
                    place.push(name.clone());
                    shape.at(value, place)?;
                    place.pop();
                }
            }
        }
        if let (Value::Array(list), Some(shape)) = (value, &self.items) {
            for (n, value) in list.iter().enumerate() {
                place.push(n.to_string());
                shape.at(value, place)?;
                place.pop();
            }
        }
        Ok(())
    }
}

fn types(value: &Value) -> Option<Vec<Type>> {
    let one = |value: &Value| {
        let name = value.as_str()?;
        let (_, kind) = TYPES.iter().find(|(known, _)| *known == name)?;
        Some(*kind)
    };
    match value {
        Value::Array(listed) if !listed.is_empty() => listed.iter().map(one).collect(),
        _ => one(value).map(|kind| vec![kind]),
    }
}

/// Keeps the tighter of two bounds on the same side.
fn tighten(held: &mut Option<Bound>, new: Bound, tighter: fn(&f64, &f64) -> bool) {
    let replaced = match held {
        None => true,
        Some(old) => tighter(&new.limit, &old.limit) || new.outside && new.limit == old.limit,
    };
    if replaced {
        *held = Some(new);
    }
}

/// Whether two values are the same one: 1 and 1.0 are.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x == y || x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(name, x)| y.get(name).is_some_and(|y| same(x, y)))
        }
        _ => a == b,
    }
}

fn named(place: &str) -> &str {
    if place.is_empty() {
        "the record"
    } else {
        place
    }
}
