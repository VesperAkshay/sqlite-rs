//! SQLite row-value expression comparisons and three-valued `NULL` logic.

use std::cmp::Ordering;

use sqlite_types::Value;

use crate::execution::EngineError;
use crate::sql::BinaryOp;

/// Compares two equal-length row values under SQLite three-valued `NULL` logic.
///
/// Supports `=`, `!=`/`<>`, `<`, `<=`, `>`, `>=`, `IS`, and `IS NOT`.
///
/// # Errors
///
/// Returns [`EngineError`] on arity mismatch or unsupported comparison operator.
pub(crate) fn compare_row_values(
    op: BinaryOp,
    lhs: &[Value],
    rhs: &[Value],
) -> Result<Value, EngineError> {
    if lhs.len() != rhs.len() {
        return Err(EngineError::Execution(format!(
            "row value misused: left has {} columns, right has {}",
            lhs.len(),
            rhs.len()
        )));
    }

    let result = match op {
        BinaryOp::Eq => eval_row_eq(lhs, rhs),
        BinaryOp::Neq => eval_row_eq(lhs, rhs).map(|eq| !eq),
        BinaryOp::Is => Some(eval_row_is(lhs, rhs)),
        BinaryOp::IsNot => Some(!eval_row_is(lhs, rhs)),
        BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte => eval_row_order(op, lhs, rhs),
        _ => {
            return Err(EngineError::Execution(format!(
                "unsupported row value comparison operator: {op:?}"
            )));
        }
    };

    Ok(opt_bool_to_value(result))
}

/// Evaluates `val [NOT] BETWEEN low AND high` for equal-length row values.
///
/// # Errors
///
/// Returns [`EngineError`] on arity mismatch.
pub(crate) fn eval_row_value_between(
    val: &[Value],
    low: &[Value],
    high: &[Value],
    negated: bool,
) -> Result<Value, EngineError> {
    if val.len() != low.len() || val.len() != high.len() {
        return Err(EngineError::Execution(
            "row value misused: BETWEEN operands must have the same number of columns".to_owned(),
        ));
    }

    let ge_low = eval_row_order(BinaryOp::Gte, val, low);
    let le_high = eval_row_order(BinaryOp::Lte, val, high);
    let in_range = three_valued_and(ge_low, le_high);
    let result = if negated {
        in_range.map(|b| !b)
    } else {
        in_range
    };

    Ok(opt_bool_to_value(result))
}

/// Evaluates `lhs [NOT] IN (rhs_rows...)` for equal-length row values under SQLite three-valued logic.
///
/// # Errors
///
/// Returns [`EngineError`] on arity mismatch.
pub(crate) fn eval_row_value_in(
    lhs: &[Value],
    rhs_rows: &[Vec<Value>],
    negated: bool,
) -> Result<Value, EngineError> {
    for row in rhs_rows {
        if row.len() != lhs.len() {
            return Err(EngineError::Execution(format!(
                "sub-select returns {} columns - expected {}",
                row.len(),
                lhs.len()
            )));
        }
    }

    let mut saw_null = false;
    for row in rhs_rows {
        match eval_row_eq(lhs, row) {
            Some(true) => return Ok(Value::Integer(i64::from(!negated))),
            None => saw_null = true,
            Some(false) => {}
        }
    }

    if saw_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Integer(i64::from(negated)))
    }
}

/// Evaluates tuple `=` under SQLite three-valued logic.
///
/// Equivalent to `(l0 = r0) AND (l1 = r1) AND ...`:
/// any definitely unequal non-`NULL` pair short-circuits to `Some(false)`,
/// otherwise any `NULL` pair yields `None`.
fn eval_row_eq(lhs: &[Value], rhs: &[Value]) -> Option<bool> {
    let mut saw_null = false;
    for (l, r) in lhs.iter().zip(rhs.iter()) {
        if matches!(l, Value::Null) || matches!(r, Value::Null) {
            saw_null = true;
            continue;
        }
        if l.sqlite_cmp(r) != Ordering::Equal {
            return Some(false);
        }
    }
    if saw_null { None } else { Some(true) }
}

/// Evaluates null-safe tuple `IS`.
fn eval_row_is(lhs: &[Value], rhs: &[Value]) -> bool {
    lhs.iter()
        .zip(rhs.iter())
        .all(|(l, r)| l.sqlite_cmp(r) == Ordering::Equal)
}

/// Evaluates lexicographical tuple ordering (`<`, `<=`, `>`, `>=`) under SQLite three-valued logic.
///
/// Scans left to right and stops at the first `NULL` operand (returning `None`)
/// or the first non-equal non-`NULL` pair.
fn eval_row_order(op: BinaryOp, lhs: &[Value], rhs: &[Value]) -> Option<bool> {
    for (l, r) in lhs.iter().zip(rhs.iter()) {
        if matches!(l, Value::Null) || matches!(r, Value::Null) {
            return None;
        }
        match l.sqlite_cmp(r) {
            Ordering::Equal => {}
            Ordering::Less => return Some(matches!(op, BinaryOp::Lt | BinaryOp::Lte)),
            Ordering::Greater => return Some(matches!(op, BinaryOp::Gt | BinaryOp::Gte)),
        }
    }
    Some(matches!(op, BinaryOp::Lte | BinaryOp::Gte))
}

#[inline]
const fn three_valued_and(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

#[inline]
const fn opt_bool_to_value(result: Option<bool>) -> Value {
    match result {
        Some(true) => Value::Integer(1),
        Some(false) => Value::Integer(0),
        None => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(v: i64) -> Value {
        Value::Integer(v)
    }

    fn real(v: f64) -> Value {
        Value::Real(v)
    }

    fn text(s: &str) -> Value {
        Value::Text(s.to_owned())
    }

    fn blob(b: &[u8]) -> Value {
        Value::Blob(b.to_vec())
    }

    #[test]
    fn short_circuit_and_three_valued_ordering() {
        assert_eq!(
            compare_row_values(BinaryOp::Lt, &[int(1), Value::Null], &[int(2), int(0)]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Lt, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(BinaryOp::Lte, &[int(1), Value::Null], &[int(2), int(0)]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Lte, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(BinaryOp::Gt, &[int(1), Value::Null], &[int(0), int(0)]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Gt, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(BinaryOp::Gte, &[int(1), Value::Null], &[int(0), int(0)]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Gte, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            Value::Null
        );
        // Ordering stops at first NULL even if a later column differs.
        assert_eq!(
            compare_row_values(
                BinaryOp::Lt,
                &[int(1), Value::Null, int(3)],
                &[int(1), int(2), int(4)]
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(
                BinaryOp::Gt,
                &[int(1), Value::Null, int(3)],
                &[int(1), int(2), int(4)]
            )
            .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn equality_and_null_safe_is() {
        assert_eq!(
            compare_row_values(BinaryOp::Eq, &[int(1), Value::Null], &[int(2), int(0)]).unwrap(),
            int(0)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Eq, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(BinaryOp::Eq, &[int(1), Value::Null], &[int(1), Value::Null])
                .unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(BinaryOp::Neq, &[int(1), Value::Null], &[int(2), int(0)]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Neq, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            Value::Null
        );
        assert_eq!(
            compare_row_values(
                BinaryOp::Neq,
                &[int(1), Value::Null],
                &[int(1), Value::Null]
            )
            .unwrap(),
            Value::Null
        );
        // Equality is conjunctive across all positions: later mismatch overrides earlier NULL.
        assert_eq!(
            compare_row_values(
                BinaryOp::Eq,
                &[int(1), Value::Null, int(3)],
                &[int(1), int(2), int(4)]
            )
            .unwrap(),
            int(0)
        );
        assert_eq!(
            compare_row_values(
                BinaryOp::Neq,
                &[int(1), Value::Null, int(3)],
                &[int(1), int(2), int(4)]
            )
            .unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Eq, &[Value::Null, int(1)], &[Value::Null, int(2)])
                .unwrap(),
            int(0)
        );
        assert_eq!(
            compare_row_values(
                BinaryOp::Neq,
                &[Value::Null, int(1)],
                &[Value::Null, int(2)]
            )
            .unwrap(),
            int(1)
        );

        // IS / IS NOT
        assert_eq!(
            compare_row_values(BinaryOp::Is, &[int(1), Value::Null], &[int(1), Value::Null])
                .unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::IsNot, &[int(1), Value::Null], &[int(1), int(0)]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(
                BinaryOp::IsNot,
                &[int(1), Value::Null],
                &[int(1), Value::Null]
            )
            .unwrap(),
            int(0)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Is, &[Value::Null, int(1)], &[Value::Null, int(2)])
                .unwrap(),
            int(0)
        );
    }

    #[test]
    fn type_ordering_and_numeric_cross_type() {
        assert_eq!(
            compare_row_values(BinaryOp::Eq, &[int(1), text("a")], &[real(1.0), text("a")])
                .unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Lt, &[int(1), real(2.0)], &[int(1), text("2")]).unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(BinaryOp::Lt, &[int(1), text("z")], &[int(1), blob(&[0])]).unwrap(),
            int(1)
        );
        // Large i64 vs rounded f64 precision matching SQLite.
        let large = (1_i64 << 53) + 1;
        #[allow(clippy::cast_precision_loss)]
        let rounded = (1_i64 << 53) as f64;
        assert_eq!(
            compare_row_values(
                BinaryOp::Gt,
                &[int(large), int(0)],
                &[real(rounded), int(0)]
            )
            .unwrap(),
            int(1)
        );
        assert_eq!(
            compare_row_values(
                BinaryOp::Eq,
                &[int(large), int(0)],
                &[real(rounded), int(0)]
            )
            .unwrap(),
            int(0)
        );
    }

    #[test]
    fn between_three_valued_logic() {
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(0), int(0)],
                &[int(2), int(0)],
                false
            )
            .unwrap(),
            int(1)
        );
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(1), int(0)],
                &[int(2), int(0)],
                false
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(0), int(0)],
                &[int(1), int(0)],
                false
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(0), int(0)],
                &[int(2), int(0)],
                true
            )
            .unwrap(),
            int(0)
        );
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(1), int(0)],
                &[int(2), int(0)],
                true
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(2), int(0)],
                &[int(0), int(0)],
                false
            )
            .unwrap(),
            int(0)
        );
        assert_eq!(
            eval_row_value_between(
                &[int(1), Value::Null],
                &[int(2), int(0)],
                &[int(0), int(0)],
                true
            )
            .unwrap(),
            int(1)
        );
    }

    #[test]
    fn in_and_not_in_three_valued_logic() {
        // Empty RHS
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &[], false).unwrap(),
            int(0)
        );
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &[], true).unwrap(),
            int(1)
        );

        // Partial NULL matches
        let rhs_a = vec![vec![int(1), int(2)], vec![int(3), int(4)]];
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &rhs_a, false).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &rhs_a, true).unwrap(),
            Value::Null
        );

        let rhs_b = vec![vec![int(1), int(2)], vec![int(2), int(3)]];
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &rhs_b, false).unwrap(),
            Value::Null
        );

        let rhs_c = vec![vec![int(2), int(2)]];
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &rhs_c, false).unwrap(),
            int(0)
        );
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null], &rhs_c, true).unwrap(),
            int(1)
        );

        // Exact match overrides NULL in another candidate row
        let rhs_d = vec![vec![int(1), Value::Null], vec![int(1), int(2)]];
        assert_eq!(
            eval_row_value_in(&[int(1), int(2)], &rhs_d, false).unwrap(),
            int(1)
        );
        assert_eq!(
            eval_row_value_in(&[int(1), int(2)], &rhs_d, true).unwrap(),
            int(0)
        );

        // Later mismatch overrides earlier NULL in the same candidate row
        let rhs_e = vec![vec![int(1), int(2), int(4)]];
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null, int(3)], &rhs_e, false).unwrap(),
            int(0)
        );
        assert_eq!(
            eval_row_value_in(&[int(1), Value::Null, int(3)], &rhs_e, true).unwrap(),
            int(1)
        );
    }

    #[test]
    fn arity_mismatch_and_unsupported_op_errors() {
        assert!(compare_row_values(BinaryOp::Eq, &[int(1)], &[int(1), int(2)]).is_err());
        assert!(compare_row_values(BinaryOp::Add, &[int(1), int(2)], &[int(1), int(2)]).is_err());
        assert!(
            eval_row_value_between(&[int(1), int(2)], &[int(1)], &[int(2), int(3)], false).is_err()
        );
        assert!(
            eval_row_value_in(
                &[int(1), int(2)],
                &[vec![int(1), int(2)], vec![int(3)]],
                false
            )
            .is_err()
        );
    }
}
