//! Connection-local registration.
use crate::{
    Metric, VectorBit, VectorF32, VectorI8, decode, dense, distance, invalid, search::Search,
};
use sqlite_core::{
    __internal::{JournalStore, LockableStore, WritablePageStore},
    Database, Error, FunctionFlags, Value, ValueRef,
};

fn blob(v: ValueRef<'_>) -> Result<&[u8], Error> {
    if let ValueRef::Blob(b) = v {
        Ok(b)
    } else {
        Err(invalid("expected vector BLOB"))
    }
}
fn unary(name: &str, v: ValueRef<'_>) -> Result<Value, Error> {
    if let ValueRef::Text(json) = v {
        let x = VectorF32::parse_json(json)?;
        return Ok(Value::Blob(match name {
            "vec_f32" => x.0,
            "vec_i8" => x.quantize_i8().0,
            "vec_bit" => x.quantize_bit()?.0,
            _ => return Err(invalid("expected vector BLOB")),
        }));
    }
    let b = blob(v)?;
    Ok(match name {
        "vec_f32" => Value::Blob(VectorF32::from_bytes(b)?.0),
        "vec_i8" => Value::Blob(VectorI8::from_bytes(b)?.0),
        "vec_bit" => Value::Blob(VectorBit::from_bytes(b)?.0),
        "vec_dim" => Value::Integer(
            i64::try_from(decode(b)?.0.len() / 4).map_err(|_| invalid("dimension overflow"))?,
        ),
        "vec_norm" => Value::Real(decode(b)?.norm()),
        "vec_normalize" => Value::Blob(decode(b)?.normalize().0),
        "vec_quantize_i8" => Value::Blob(VectorF32::from_bytes(b)?.quantize_i8().0),
        "vec_quantize_bit" => Value::Blob(decode(b)?.quantize_bit()?.0),
        _ => Value::Text(decode(b)?.to_json()),
    })
}
fn binary(name: &str, a: &[u8], b: &[u8]) -> Result<Value, Error> {
    if name == "vec_distance_hamming" {
        return Ok(Value::Integer(
            i64::try_from(distance::hamming(a, b)?).map_err(|_| invalid("distance overflow"))?,
        ));
    }
    let a = dense(a)?;
    let b = dense(b)?;
    Ok(Value::Real(match name {
        "vec_distance_cosine" => a.score(b, Metric::Cosine)?,
        "vec_distance_dot" => a.score(b, Metric::Dot)?,
        "vec_dot" => -a.score(b, Metric::Dot)?,
        "vec_distance_l2" => a.score(b, Metric::Squared)?.sqrt(),
        _ => a.score(b, Metric::Squared)?,
    }))
}
/// Register deterministic scalar functions and exact search on this connection.
/// # Errors
/// Returns registration failures from the engine.
pub fn register<S: LockableStore + WritablePageStore, J: JournalStore>(
    db: &mut Database<S, J>,
) -> Result<(), Error> {
    for name in [
        "vec_f32",
        "vec_i8",
        "vec_bit",
        "vec_dim",
        "vec_norm",
        "vec_normalize",
        "vec_quantize_i8",
        "vec_quantize_bit",
        "vec_to_json",
    ] {
        db.create_scalar_function(name, 1, FunctionFlags::DETERMINISTIC, move |a| match a {
            [ValueRef::Null] => Ok(Value::Null),
            [v] => unary(name, *v),
            _ => Err(invalid("expected one vector")),
        })?;
    }
    for name in [
        "vec_distance_hamming",
        "vec_distance_cosine",
        "vec_distance_dot",
        "vec_dot",
        "vec_distance_l2",
        "vec_distance_l2_sq",
    ] {
        db.create_scalar_function(name, 2, FunctionFlags::DETERMINISTIC, move |a| match a {
            [ValueRef::Null, _] | [_, ValueRef::Null] => Ok(Value::Null),
            [x, y] => binary(name, blob(*x)?, blob(*y)?),
            _ => Err(invalid("expected two vectors")),
        })?;
    }
    db.create_table_valued_function("vec_search", Search(false))?;
    db.create_table_valued_function("vec_rerank", Search(true))
}
