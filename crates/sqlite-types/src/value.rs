//! SQLite values, storage classes, affinity, and comparison.

use std::cmp::Ordering;

/// SQLite's five storage classes.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL NULL.
    Null,
    /// Signed 64-bit integer.
    Integer(i64),
    /// IEEE-754 floating-point number.
    Real(f64),
    /// UTF-8 text.
    Text(String),
    /// Arbitrary bytes.
    Blob(Vec<u8>),
}

/// Borrowed view of a SQLite value used for allocation-free record comparison.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueRef<'a> {
    /// SQL NULL.
    Null,
    /// Signed 64-bit integer.
    Integer(i64),
    /// IEEE-754 floating-point number.
    Real(f64),
    /// UTF-8 text.
    Text(&'a str),
    /// Arbitrary bytes.
    Blob(&'a [u8]),
}

impl ValueRef<'_> {
    /// Returns the SQLite storage-class rank used for sorting.
    ///
    /// NULL < numeric < TEXT < BLOB.
    #[must_use]
    pub const fn sort_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Integer(_) | Self::Real(_) => 1,
            Self::Text(_) => 2,
            Self::Blob(_) => 3,
        }
    }

    /// Converts this borrowed value into an owned [`Value`].
    #[must_use]
    pub fn to_owned(self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Integer(v) => Value::Integer(v),
            Self::Real(v) => Value::Real(v),
            Self::Text(s) => Value::Text(s.to_owned()),
            Self::Blob(b) => Value::Blob(b.to_vec()),
        }
    }

    /// Compares two borrowed values using SQLite's storage-class ordering and `collation`.
    #[must_use]
    pub fn sqlite_cmp_collation(&self, other: Self, collation: Collation) -> Ordering {
        let rank_cmp = self.sort_rank().cmp(&other.sort_rank());

        if rank_cmp != Ordering::Equal {
            return rank_cmp;
        }

        match (*self, other) {
            (Self::Integer(a), Self::Integer(b)) => a.cmp(&b),

            (Self::Real(a), Self::Real(b)) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),

            (Self::Integer(a), Self::Real(b)) => compare_integer_real(a, b),

            (Self::Real(a), Self::Integer(b)) => compare_integer_real(b, a).reverse(),

            (Self::Text(a), Self::Text(b)) => compare_text(a, b, collation),

            (Self::Blob(a), Self::Blob(b)) => a.cmp(b),

            _ => Ordering::Equal,
        }
    }
}

impl Value {
    /// Borrows this value as a zero-allocation [`ValueRef`].
    #[must_use]
    pub fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Null => ValueRef::Null,
            Self::Integer(v) => ValueRef::Integer(*v),
            Self::Real(v) => ValueRef::Real(*v),
            Self::Text(s) => ValueRef::Text(s.as_str()),
            Self::Blob(b) => ValueRef::Blob(b.as_slice()),
        }
    }

    /// Returns the SQLite storage-class name.
    #[must_use]
    pub const fn storage_class(&self) -> &'static str {
        match self {
            Self::Null => "NULL",
            Self::Integer(_) => "INTEGER",
            Self::Real(_) => "REAL",
            Self::Text(_) => "TEXT",
            Self::Blob(_) => "BLOB",
        }
    }

    /// Returns the SQLite storage-class rank used for sorting.
    ///
    /// NULL < numeric < TEXT < BLOB.
    #[must_use]
    pub const fn sort_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Integer(_) | Self::Real(_) => 1,
            Self::Text(_) => 2,
            Self::Blob(_) => 3,
        }
    }

    /// Compares values using SQLite's storage-class ordering.
    ///
    /// This implements the basic ordering rules (`BINARY` collation for TEXT).
    #[must_use]
    pub fn sqlite_cmp(&self, other: &Self) -> Ordering {
        self.sqlite_cmp_collation(other, Collation::Binary)
    }

    /// Compares values using SQLite's storage-class ordering and the specified text [`Collation`].
    #[must_use]
    pub fn sqlite_cmp_collation(&self, other: &Self, collation: Collation) -> Ordering {
        self.as_ref()
            .sqlite_cmp_collation(other.as_ref(), collation)
    }
}

/// SQLite built-in string comparison collations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Collation {
    /// Bytewise UTF-8 comparison (`BINARY`, SQLite default).
    #[default]
    Binary,
    /// ASCII-only case-insensitive comparison (`NOCASE`).
    NoCase,
    /// Trailing ASCII space-trimmed comparison (`RTRIM`).
    Rtrim,
    /// Opaque key owned by a live custom collation registration.
    Custom(u32),
}

/// Key-column ordering metadata for a SQLite index column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IndexColumnSpec {
    /// String collation sequence for this key column.
    pub collation: Collation,
    /// Whether this key column is sorted descending (`DESC`).
    pub descending: bool,
}

/// Compares two decoded index records according to per-column [`IndexColumnSpec`] rules.
///
/// Any trailing columns beyond `specs.len()` (such as the appended `rowid` tie-breaker)
/// are compared using ascending [`Collation::Binary`] order.
#[must_use]
pub fn compare_index_keys(a: &[Value], b: &[Value], specs: &[IndexColumnSpec]) -> Ordering {
    for (idx, (va, vb)) in a.iter().zip(b.iter()).enumerate() {
        let spec = specs.get(idx).copied().unwrap_or_default();
        let mut ord = va.sqlite_cmp_collation(vb, spec.collation);
        if spec.descending {
            ord = ord.reverse();
        }
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[inline(never)]
fn compare_custom(id: u32, a: &str, b: &str) -> Ordering {
    let cmp = registry()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&id)
        .and_then(std::sync::Weak::upgrade);
    cmp.map_or(Ordering::Equal, |c| (c.compare)(a, b))
}
fn compare_text(a: &str, b: &str, collation: Collation) -> Ordering {
    match collation {
        Collation::Custom(id) => compare_custom(id, a, b),
        Collation::Binary => a.as_bytes().cmp(b.as_bytes()),
        Collation::NoCase => a
            .bytes()
            .map(|byte| byte.to_ascii_lowercase())
            .cmp(b.bytes().map(|byte| byte.to_ascii_lowercase())),
        Collation::Rtrim => a
            .trim_end_matches(' ')
            .as_bytes()
            .cmp(b.trim_end_matches(' ').as_bytes()),
    }
}

/// SQLite column type affinity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Affinity {
    /// INTEGER affinity.
    Integer,
    /// TEXT affinity.
    Text,
    /// BLOB affinity.
    Blob,
    /// REAL affinity.
    Real,
    /// NUMERIC affinity.
    Numeric,
}

impl Affinity {
    /// Determines affinity from a declared column type.
    ///
    /// The matching rules follow SQLite's declared-type affinity rules.
    #[must_use]
    pub fn from_declared_type(declared_type: &str) -> Self {
        let upper = declared_type.to_ascii_uppercase();

        if upper.contains("INT") {
            Self::Integer
        } else if upper.contains("CHAR") || upper.contains("CLOB") || upper.contains("TEXT") {
            Self::Text
        } else if upper.is_empty() || upper.contains("BLOB") {
            Self::Blob
        } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
            Self::Real
        } else {
            Self::Numeric
        }
    }
}

/// Compares an integer and a floating-point value without blindly converting
/// the integer to f64, which could lose precision.
fn compare_integer_real(integer: i64, real: f64) -> Ordering {
    if real.is_nan() {
        return Ordering::Equal;
    }

    // -2^63 is exactly representable in f64.
    if real < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }

    // 2^63 is the first integer not representable by i64.
    if real >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }

    // `real` is bounded to [-2^63, 2^63), so truncation toward zero cannot overflow i64.
    #[allow(clippy::cast_possible_truncation)]
    let truncated = real as i64;

    match integer.cmp(&truncated) {
        Ordering::Equal => {
            let truncated_float = real.trunc();

            if real > truncated_float {
                Ordering::Less
            } else if real < truncated_float {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
        other => other,
    }
}

// IndexColumnSpec stays Copy. Names are resolved by the owning connection,
// and a plan may only execute while its registration generation is current.
type Comparator = dyn Fn(&str, &str) -> Ordering + Send + Sync;
type Registry = std::sync::RwLock<std::collections::HashMap<u32, std::sync::Weak<CustomCollation>>>;
fn registry() -> &'static Registry {
    static ALL: std::sync::OnceLock<Registry> = std::sync::OnceLock::new();
    ALL.get_or_init(Registry::default)
}
/// Lifetime token for a user-defined ordering.
pub struct CustomCollation {
    id: u32,
    compare: Box<Comparator>,
}
impl CustomCollation {
    /// Allocate an independent comparison key for one connection.
    pub fn register(
        compare: impl Fn(&str, &str) -> Ordering + Send + Sync + 'static,
    ) -> std::sync::Arc<Self> {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let mut map = registry()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let id = loop {
            let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !map.contains_key(&id) {
                break id;
            }
        };
        let token = std::sync::Arc::new(Self {
            id,
            compare: Box::new(compare),
        });
        map.insert(id, std::sync::Arc::downgrade(&token));
        token
    }
    /// Key valid while this registration is held.
    #[must_use]
    pub const fn key(&self) -> Collation {
        Collation::Custom(self.id)
    }
}
impl Drop for CustomCollation {
    fn drop(&mut self) {
        registry()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_class_names_are_correct() {
        assert_eq!(Value::Null.storage_class(), "NULL");
        assert_eq!(Value::Integer(7).storage_class(), "INTEGER");
        assert_eq!(Value::Real(1.5).storage_class(), "REAL");
        assert_eq!(Value::Text("x".into()).storage_class(), "TEXT");
        assert_eq!(Value::Blob(vec![0]).storage_class(), "BLOB");
    }

    #[test]
    fn declared_type_affinity_matches_sqlite_rules() {
        assert_eq!(Affinity::from_declared_type("INTEGER"), Affinity::Integer);
        assert_eq!(Affinity::from_declared_type("VARCHAR(255)"), Affinity::Text);
        assert_eq!(Affinity::from_declared_type("TEXT"), Affinity::Text);
        assert_eq!(Affinity::from_declared_type("BLOB"), Affinity::Blob);
        assert_eq!(Affinity::from_declared_type(""), Affinity::Blob);
        assert_eq!(Affinity::from_declared_type("REAL"), Affinity::Real);
        assert_eq!(Affinity::from_declared_type("DOUBLE"), Affinity::Real);
        assert_eq!(
            Affinity::from_declared_type("DECIMAL(10,2)"),
            Affinity::Numeric
        );
    }

    #[test]
    fn storage_class_sort_order_is_correct() {
        assert_eq!(Value::Null.sort_rank(), 0);
        assert_eq!(Value::Integer(1).sort_rank(), 1);
        assert_eq!(Value::Real(1.0).sort_rank(), 1);
        assert_eq!(Value::Text("a".into()).sort_rank(), 2);
        assert_eq!(Value::Blob(vec![]).sort_rank(), 3);
    }

    #[test]
    fn integer_and_real_comparison_works() {
        assert_eq!(
            Value::Integer(10).sqlite_cmp(&Value::Real(10.0)),
            Ordering::Equal
        );

        assert_eq!(
            Value::Integer(10).sqlite_cmp(&Value::Real(10.5)),
            Ordering::Less
        );

        assert_eq!(
            Value::Integer(11).sqlite_cmp(&Value::Real(10.5)),
            Ordering::Greater
        );
    }

    #[test]
    fn values_follow_storage_class_order() {
        assert_eq!(Value::Null.sqlite_cmp(&Value::Integer(1)), Ordering::Less);

        assert_eq!(
            Value::Integer(1).sqlite_cmp(&Value::Text("1".into())),
            Ordering::Less
        );

        assert_eq!(
            Value::Text("1".into()).sqlite_cmp(&Value::Blob(b"1".to_vec())),
            Ordering::Less
        );
    }

    #[test]
    fn composite_index_ordering_handles_collations_desc_and_nulls() {
        assert_eq!(
            Value::Text("Alpha".into())
                .sqlite_cmp_collation(&Value::Text("alpha".into()), Collation::NoCase),
            Ordering::Equal
        );
        assert_eq!(
            Value::Text("abc  ".into())
                .sqlite_cmp_collation(&Value::Text("abc".into()), Collation::Rtrim),
            Ordering::Equal
        );

        let specs = [
            IndexColumnSpec {
                collation: Collation::NoCase,
                descending: false,
            },
            IndexColumnSpec {
                collation: Collation::Binary,
                descending: true,
            },
        ];

        // Col 0 ASC NOCASE: NULL < "alpha" < "Beta"
        // Col 1 DESC: higher numbers sort BEFORE lower numbers, NULL sorts LAST.
        let k1 = vec![Value::Null, Value::Integer(10), Value::Integer(1)];
        let k2 = vec![
            Value::Text("alpha".into()),
            Value::Integer(50),
            Value::Integer(2),
        ];
        let k3 = vec![
            Value::Text("ALPHA".into()),
            Value::Integer(10),
            Value::Integer(3),
        ];
        let k4 = vec![Value::Text("ALPHA".into()), Value::Null, Value::Integer(4)];
        let k5 = vec![
            Value::Text("Beta".into()),
            Value::Integer(99),
            Value::Integer(5),
        ];

        assert_eq!(compare_index_keys(&k1, &k2, &specs), Ordering::Less);
        assert_eq!(compare_index_keys(&k2, &k3, &specs), Ordering::Less);
        assert_eq!(compare_index_keys(&k3, &k4, &specs), Ordering::Less);
        assert_eq!(compare_index_keys(&k4, &k5, &specs), Ordering::Less);
    }
}
