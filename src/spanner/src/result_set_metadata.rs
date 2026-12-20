// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::google::spanner::v1 as spanner_v1;
use crate::types::Type;
use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::hash::BuildHasher;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

/// Metadata about a [`ResultSet`](crate::result::ResultSet).
///
/// # Example
///
/// ```
/// # use google_cloud_spanner::client::Spanner;
/// # use google_cloud_spanner::statement::Statement;
/// # use google_cloud_spanner::value::TypeCode;
/// # async fn test_doc() -> Result<(), Box<dyn std::error::Error>> {
/// let client = Spanner::builder().build().await?;
/// let db = client.database_client("projects/p/instances/i/databases/d").build().await?;
/// let tx = db.single_use().build();
/// let mut rs = tx.execute_query(Statement::builder("SELECT 1 AS Number").build()).await?;
///
/// let metadata = rs.metadata();
///
/// for (name, spanner_type) in metadata.column_names().iter().zip(metadata.column_types().iter()) {
///     println!("Column: {} has type: {:?}", name, spanner_type.code());
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct ResultSetMetadata {
    inner: Arc<ResultSetMetadataInner>,
}

impl ResultSetMetadata {
    pub(crate) fn new(metadata: spanner_v1::ResultSetMetadata) -> Self {
        let mut undeclared_parameters = BTreeMap::new();
        if let Some(undeclared) = metadata.undeclared_parameters {
            for field in undeclared.fields {
                let parameter_type = field.r#type.map(Type::from_proto).unwrap_or_default();
                undeclared_parameters.insert(field.name, parameter_type);
            }
        }

        let fields = metadata
            .row_type
            .map(|row_type| row_type.fields)
            .unwrap_or_default();
        let mut column_names = Vec::with_capacity(fields.len());
        let mut column_types = Vec::with_capacity(fields.len());
        for field in fields {
            column_names.push(field.name);
            let column_type = field.r#type.map(Type::from_proto).unwrap_or_default();
            column_types.push(column_type);
        }

        Self::from_parts(column_names, column_types, undeclared_parameters)
    }

    fn from_parts(
        column_names: Vec<String>,
        column_types: Vec<Type>,
        undeclared_parameters: BTreeMap<String, Type>,
    ) -> Self {
        Self {
            inner: Arc::new(ResultSetMetadataInner {
                column_names: column_names.into_boxed_slice(),
                column_types: column_types.into_boxed_slice(),
                undeclared_parameters,
                column_index: OnceLock::new(),
            }),
        }
    }

    pub(crate) fn column_index(&self, name: &str) -> Option<usize> {
        if self.inner.column_names.len() <= COLUMN_INDEX_TABLE_THRESHOLD {
            return self
                .inner
                .column_names
                .iter()
                .position(|column_name| column_name == name);
        }

        let index_table = self
            .inner
            .column_index
            .get_or_init(|| ColumnIndexTable::build(&self.inner.column_names));
        index_table.get(&self.inner.column_names, name)
    }

    /// Returns the names of the columns in the result set.
    #[inline]
    pub fn column_names(&self) -> &[String] {
        &self.inner.column_names
    }

    /// Returns the types of the columns in the result set.
    #[inline]
    pub fn column_types(&self) -> &[Type] {
        &self.inner.column_types
    }

    /// Returns the types of the undeclared parameters in the result set.
    #[inline]
    pub fn undeclared_parameters(&self) -> &BTreeMap<String, Type> {
        &self.inner.undeclared_parameters
    }
}

impl Debug for ResultSetMetadata {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        let ResultSetMetadataInner {
            column_names,
            column_types,
            undeclared_parameters,
            column_index: _,
        } = &*self.inner;
        formatter
            .debug_struct("ResultSetMetadata")
            .field("column_names", column_names)
            .field("column_types", column_types)
            .field("undeclared_parameters", undeclared_parameters)
            .finish()
    }
}

impl PartialEq for ResultSetMetadata {
    fn eq(&self, other: &Self) -> bool {
        let ResultSetMetadataInner {
            column_names,
            column_types,
            undeclared_parameters,
            column_index: _,
        } = &*self.inner;
        column_names == &other.inner.column_names
            && column_types == &other.inner.column_types
            && undeclared_parameters == &other.inner.undeclared_parameters
    }
}

struct ResultSetMetadataInner {
    column_names: Box<[String]>,
    column_types: Box<[Type]>,
    undeclared_parameters: BTreeMap<String, Type>,
    column_index: OnceLock<ColumnIndexTable>,
}

// Up to 16 columns, a linear scan over `column_names` beats hashing on both single-row
// lookups and multi-row scans of mixed-length names (mismatched lengths skip comparing
// string bytes altogether) with zero allocation. Wider schemas build a lazy index table
// on the first named lookup so multi-row lookups stay O(1), trading a one-time build on
// wide single-row queries.
const COLUMN_INDEX_TABLE_THRESHOLD: usize = 16;

// Small read-only hash table that maps a column name to its position in
// `column_names` for wide result sets. We use it instead of `HashMap`
// because a `HashMap` in `std` would require copying every column name.
struct ColumnIndexTable {
    hasher: RandomState,
    // Stores `index + 1` into `column_names` instead of cloning the strings,
    // using `None` for empty slots. The length is a power of two (for fast
    // wrap-around) and stays at most half full so collisions stay rare and
    // loops can't spin forever without seeing `None`.
    slots: Box<[Option<NonZeroUsize>]>,
}

impl ColumnIndexTable {
    #[cold]
    #[inline(never)]
    fn build(column_names: &[String]) -> Self {
        Self::build_with_hasher(column_names, RandomState::new())
    }

    fn build_with_hasher(column_names: &[String], hasher: RandomState) -> Self {
        // Doubling the length and rounding up can't overflow. Each `String` is
        // 3 words wide and a slice is capped at `isize::MAX` bytes, so `len * 2`
        // is always well below `isize::MAX`.
        let capacity = (column_names.len() * 2).next_power_of_two();
        let mask = capacity - 1;
        let mut slots: Box<[Option<NonZeroUsize>]> = vec![None; capacity].into_boxed_slice();

        for (index, column_name) in column_names.iter().enumerate() {
            let mut slot = (hasher.hash_one(column_name.as_str()) as usize) & mask;
            loop {
                let Some(existing) = slots[slot] else {
                    slots[slot] = NonZeroUsize::new(index + 1);
                    break;
                };
                if column_names[existing.get() - 1] == *column_name {
                    break;
                }
                slot = (slot + 1) & mask;
            }
        }
        Self { hasher, slots }
    }

    fn get(&self, column_names: &[String], name: &str) -> Option<usize> {
        let mask = self.slots.len() - 1;
        let mut slot = (self.hasher.hash_one(name) as usize) & mask;
        while let Some(existing) = self.slots[slot] {
            let index = existing.get() - 1;
            if column_names[index] == name {
                return Some(index);
            }
            slot = (slot + 1) & mask;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types;
    use crate::types::TypeCode;
    use std::mem::size_of;
    use std::panic::{RefUnwindSafe, UnwindSafe};
    use std::sync::Barrier;
    use std::thread;

    impl ResultSetMetadata {
        pub(crate) fn from_columns(column_names: Vec<String>, column_types: Vec<Type>) -> Self {
            Self::from_parts(column_names, column_types, BTreeMap::new())
        }

        pub(crate) fn has_column_index(&self) -> bool {
            self.inner.column_index.get().is_some()
        }
    }

    #[test]
    fn auto_traits() {
        static_assertions::assert_impl_all!(
            ResultSetMetadata: Clone,
            Debug,
            PartialEq,
            RefUnwindSafe,
            Send,
            Sync,
            Unpin,
            UnwindSafe
        );
    }

    #[test]
    fn metadata_is_pointer_sized() {
        assert_eq!(size_of::<ResultSetMetadata>(), size_of::<usize>());
        assert_eq!(size_of::<Option<ResultSetMetadata>>(), size_of::<usize>());
    }

    #[test]
    fn new_and_accessors() {
        let proto = spanner_v1::ResultSetMetadata {
            row_type: Some(spanner_v1::StructType {
                fields: vec![
                    spanner_v1::struct_type::Field {
                        name: "col1".to_string(),
                        r#type: Some(spanner_v1::Type {
                            code: spanner_v1::TypeCode::String.into(),
                            ..Default::default()
                        }),
                    },
                    spanner_v1::struct_type::Field {
                        name: "col2".to_string(),
                        r#type: Some(spanner_v1::Type {
                            code: spanner_v1::TypeCode::Int64.into(),
                            ..Default::default()
                        }),
                    },
                ],
            }),
            undeclared_parameters: Some(spanner_v1::StructType {
                fields: vec![spanner_v1::struct_type::Field {
                    name: "p1".to_string(),
                    r#type: Some(spanner_v1::Type {
                        code: spanner_v1::TypeCode::Bool.into(),
                        ..Default::default()
                    }),
                }],
            }),
            ..Default::default()
        };

        let metadata = ResultSetMetadata::new(proto);

        assert_eq!(
            metadata.column_names(),
            &["col1".to_string(), "col2".to_string()]
        );
        assert_eq!(metadata.column_types().len(), 2);
        assert_eq!(metadata.column_types()[0].code(), TypeCode::String);
        assert_eq!(metadata.column_types()[1].code(), TypeCode::Int64);
        assert_eq!(metadata.undeclared_parameters().len(), 1);
        assert_eq!(
            metadata
                .undeclared_parameters()
                .get("p1")
                .map(|parameter_type| parameter_type.code()),
            Some(TypeCode::Bool)
        );

        let empty = ResultSetMetadata::new(spanner_v1::ResultSetMetadata::default());
        assert!(empty.column_names().is_empty());
        assert!(empty.column_types().is_empty());
        assert!(empty.undeclared_parameters().is_empty());
        assert_eq!(empty.column_index("col0"), None);
        assert_eq!(empty.column_index(""), None);

        let empty_row_type = ResultSetMetadata::new(spanner_v1::ResultSetMetadata {
            row_type: Some(spanner_v1::StructType { fields: Vec::new() }),
            ..Default::default()
        });
        assert!(empty_row_type.column_names().is_empty());
        assert!(empty_row_type.column_types().is_empty());
        assert_eq!(empty_row_type.column_index("col0"), None);

        let untyped = ResultSetMetadata::new(spanner_v1::ResultSetMetadata {
            row_type: Some(spanner_v1::StructType {
                fields: vec![spanner_v1::struct_type::Field {
                    name: "untyped".to_string(),
                    r#type: None,
                }],
            }),
            undeclared_parameters: Some(spanner_v1::StructType {
                fields: vec![spanner_v1::struct_type::Field {
                    name: "p_untyped".to_string(),
                    r#type: None,
                }],
            }),
            ..Default::default()
        });
        assert_eq!(untyped.column_types()[0].code(), TypeCode::Unspecified);
        assert_eq!(
            untyped
                .undeclared_parameters()
                .get("p_untyped")
                .map(Type::code),
            Some(TypeCode::Unspecified)
        );
    }

    #[test]
    fn narrow_table_skips_column_index_table() {
        let threshold = COLUMN_INDEX_TABLE_THRESHOLD;
        let mut names: Vec<String> = (0..threshold).map(|index| format!("col{index}")).collect();
        names[1] = "dup".to_string();
        names[threshold - 2] = "dup".to_string();
        let column_types = vec![types::string(); threshold];
        let metadata = ResultSetMetadata::from_columns(names, column_types);

        assert_eq!(metadata.column_index("col0"), Some(0));
        assert_eq!(metadata.column_index("dup"), Some(1));
        assert_eq!(
            metadata.column_index(&format!("col{}", threshold - 1)),
            Some(threshold - 1)
        );
        assert_eq!(metadata.column_index("missing"), None);
        assert!(
            !metadata.has_column_index(),
            "narrow metadata must not allocate the index table"
        );
    }

    #[test]
    fn wide_table_boundary_initializes_column_index() {
        let column_count = COLUMN_INDEX_TABLE_THRESHOLD + 1;
        let names: Vec<String> = (0..column_count)
            .map(|index| format!("col{index}"))
            .collect();
        let metadata = ResultSetMetadata::from_columns(names, vec![types::string(); column_count]);

        assert!(!metadata.has_column_index());
        assert_eq!(
            metadata.column_index(&format!("col{}", column_count - 1)),
            Some(column_count - 1)
        );
        assert!(metadata.has_column_index());
    }

    #[test]
    fn wide_table_builds_column_index_lazily_and_resolves_first_duplicate() {
        let column_count = COLUMN_INDEX_TABLE_THRESHOLD + 4;
        let mut names: Vec<String> = (0..column_count)
            .map(|index| format!("col{index}"))
            .collect();
        names[1] = "dup".to_string();
        names[column_count - 2] = "dup".to_string();
        names[2] = String::new();
        names[column_count - 1] = String::new();
        let column_types = vec![types::int64(); column_count];

        let metadata = ResultSetMetadata::from_columns(names, column_types);
        let cloned = metadata.clone();

        assert!(
            !metadata.has_column_index(),
            "column index table must stay uninitialized before named lookups"
        );
        assert_eq!(metadata.column_index("col9"), Some(9));
        assert!(
            metadata.has_column_index(),
            "wide metadata must initialize column index table on named lookup"
        );
        assert!(
            cloned.has_column_index(),
            "cloned metadata must share the initialized column index table"
        );
        assert_eq!(metadata.column_index("col0"), Some(0));
        assert_eq!(metadata.column_index("COL0"), None);
        assert_eq!(metadata.column_index("dup"), Some(1));
        assert_eq!(metadata.column_index(""), Some(2));
        assert_eq!(metadata.column_index("missing"), None);
    }

    #[test]
    fn wide_table_first_lookup_miss_initializes_column_index() {
        let column_count = COLUMN_INDEX_TABLE_THRESHOLD + 1;
        let names: Vec<String> = (0..column_count)
            .map(|index| format!("col{index}"))
            .collect();
        let metadata = ResultSetMetadata::from_columns(names, vec![types::string(); column_count]);

        assert_eq!(metadata.column_index("missing"), None);
        assert!(metadata.has_column_index());
        assert_eq!(metadata.column_index("col0"), Some(0));
    }

    #[test]
    fn wide_table_capacity_boundaries_and_all_duplicates() {
        for (column_count, expected_slots) in [(32, 64), (33, 128)] {
            let names: Vec<String> = (0..column_count)
                .map(|index| format!("col{index}"))
                .collect();
            let metadata =
                ResultSetMetadata::from_columns(names, vec![types::string(); column_count]);

            for index in 0..column_count {
                assert_eq!(metadata.column_index(&format!("col{index}")), Some(index));
            }
            let table = metadata
                .inner
                .column_index
                .get()
                .expect("wide metadata should initialize the column index table");
            assert_eq!(table.slots.len(), expected_slots);
            for index in 0..column_count {
                assert_eq!(metadata.column_index(&format!("missing{index}")), None);
            }
        }

        let duplicate_count = COLUMN_INDEX_TABLE_THRESHOLD + 4;
        let duplicates = ResultSetMetadata::from_columns(
            vec!["dup".to_string(); duplicate_count],
            vec![types::string(); duplicate_count],
        );
        assert_eq!(duplicates.column_index("dup"), Some(0));
        assert_eq!(duplicates.column_index("other"), None);
        let table = duplicates
            .inner
            .column_index
            .get()
            .expect("duplicate wide metadata should initialize the column index table");
        assert_eq!(table.slots.iter().flatten().count(), 1);
    }

    #[test]
    fn column_index_table_collisions_wrap_around() {
        let hasher = RandomState::new();
        let mask = 63;
        let mut colliding: Vec<String> = (0usize..)
            .map(|index| format!("key{index}"))
            .filter(|name| (hasher.hash_one(name.as_str()) as usize) & mask == mask)
            .take(33)
            .collect();
        let missing_at_end = colliding.pop().expect("iterator yields 33 colliding names");
        let missing_at_start = (0usize..)
            .map(|index| format!("miss{index}"))
            .find(|name| (hasher.hash_one(name.as_str()) as usize) & mask == 0)
            .expect("iterator yields a name hashing to slot 0");

        let table = ColumnIndexTable::build_with_hasher(&colliding, hasher.clone());
        assert_eq!(table.slots.len(), 64);
        assert_eq!(table.slots[63], NonZeroUsize::new(1));
        for index in 1..32 {
            assert_eq!(table.slots[index - 1], NonZeroUsize::new(index + 1));
        }
        assert_eq!(table.slots[31], None);
        assert_eq!(table.slots.iter().filter(|slot| slot.is_none()).count(), 32);
        for (index, name) in colliding.iter().enumerate() {
            assert_eq!(table.get(&colliding, name), Some(index));
        }
        assert_eq!(table.get(&colliding, &missing_at_end), None);
        assert_eq!(table.get(&colliding, &missing_at_start), None);

        let mut with_duplicates = colliding[..29].to_vec();
        with_duplicates.push(colliding[0].clone());
        with_duplicates.push(colliding[1].clone());
        with_duplicates.push(colliding[28].clone());
        let duplicate_table = ColumnIndexTable::build_with_hasher(&with_duplicates, hasher);
        assert_eq!(duplicate_table.slots.len(), 64);
        assert_eq!(duplicate_table.slots.iter().flatten().count(), 29);
        assert_eq!(duplicate_table.slots[28], None);
        assert_eq!(
            duplicate_table.get(&with_duplicates, &colliding[0]),
            Some(0)
        );
        assert_eq!(
            duplicate_table.get(&with_duplicates, &colliding[1]),
            Some(1)
        );
        assert_eq!(
            duplicate_table.get(&with_duplicates, &colliding[28]),
            Some(28)
        );
        assert_eq!(duplicate_table.get(&with_duplicates, &missing_at_end), None);
    }

    #[test]
    fn column_index_table_size_invariants() {
        let empty = ColumnIndexTable::build(&[]);
        assert_eq!(empty.slots.as_ref(), [None]);
        assert_eq!(empty.get(&[], ""), None);
        assert_eq!(empty.get(&[], "missing"), None);

        for column_count in (0..=65).chain([1024, 1025]) {
            let names: Vec<String> = (0..column_count)
                .map(|index| format!("col{index}"))
                .collect();
            let table = ColumnIndexTable::build(&names);
            assert!(table.slots.len().is_power_of_two());
            assert!(table.slots.len() >= column_count * 2);
            let empty_slots = table.slots.iter().filter(|slot| slot.is_none()).count();
            assert!(empty_slots >= 1);
            assert!(empty_slots * 2 >= table.slots.len());

            for (index, name) in names.iter().enumerate() {
                assert_eq!(table.get(&names, name), Some(index));
            }
            assert_eq!(table.get(&names, "missing"), None);
        }
    }

    #[test]
    fn wide_table_handles_unusual_column_names() {
        let long_prefix = "x".repeat(200);
        let names = vec![
            String::new(),
            " ".to_string(),
            "  ".to_string(),
            " col".to_string(),
            "col ".to_string(),
            "col".to_string(),
            "col1".to_string(),
            "col10".to_string(),
            "a\0b".to_string(),
            "a\0c".to_string(),
            "col_\u{00e9}".to_string(),
            "col_e\u{0301}".to_string(),
            "列".to_string(),
            "🚀".to_string(),
            format!("{long_prefix}a"),
            format!("{long_prefix}b"),
            "COUNT(*)".to_string(),
            "a.b".to_string(),
            "`col`".to_string(),
            String::new(),
            "a\0b".to_string(),
        ];
        assert!(names.len() > COLUMN_INDEX_TABLE_THRESHOLD);
        let metadata =
            ResultSetMetadata::from_columns(names.clone(), vec![types::string(); names.len()]);

        assert_eq!(metadata.column_index(""), Some(0));
        assert!(metadata.has_column_index());
        assert_eq!(metadata.column_index("a\0b"), Some(8));
        assert_ne!(
            metadata.column_index("col_\u{00e9}"),
            metadata.column_index("col_e\u{0301}")
        );

        let missing_long = format!("{long_prefix}c");
        let extra_queries = [
            "\0",
            "a\0",
            "a",
            "\t",
            "   ",
            "COL",
            missing_long.as_str(),
            "missing",
        ];
        for query in names.iter().map(String::as_str).chain(extra_queries) {
            let expected = names.iter().position(|name| name == query);
            assert_eq!(metadata.column_index(query), expected, "query: {query:?}");
        }
    }

    #[test]
    fn wide_table_concurrent_initialization_shares_single_table() {
        let thread_count = 8;
        let column_count = COLUMN_INDEX_TABLE_THRESHOLD + 16;
        let names: Vec<String> = (0..column_count)
            .map(|index| format!("col{index}"))
            .collect();
        let metadata = ResultSetMetadata::from_columns(names, vec![types::int64(); column_count]);
        let barrier = Barrier::new(thread_count);

        let results = thread::scope(|scope| {
            let handles: Vec<_> = (0..thread_count)
                .map(|thread_index| {
                    let cloned = metadata.clone();
                    let barrier = &barrier;
                    scope.spawn(move || {
                        let target = format!("col{thread_index}");
                        barrier.wait();
                        let resolved = cloned.column_index(&target);
                        let slots_pointer = cloned
                            .inner
                            .column_index
                            .get()
                            .expect("lookup should initialize the column index table")
                            .slots
                            .as_ptr() as usize;
                        (resolved, slots_pointer)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("worker thread should not panic"))
                .collect::<Vec<_>>()
        });

        let expected_pointer = metadata
            .inner
            .column_index
            .get()
            .expect("column index table should be initialized")
            .slots
            .as_ptr() as usize;
        for (thread_index, (resolved, slots_pointer)) in results.into_iter().enumerate() {
            assert_eq!(resolved, Some(thread_index));
            assert_eq!(slots_pointer, expected_pointer);
        }
    }

    #[test]
    fn equality_and_debug_ignore_lazy_column_index() {
        let column_count = COLUMN_INDEX_TABLE_THRESHOLD + 2;
        let names: Vec<String> = (0..column_count)
            .map(|index| format!("col{index}"))
            .collect();
        let column_types = vec![types::string(); column_count];

        let first = ResultSetMetadata::from_columns(names.clone(), column_types.clone());
        let second = ResultSetMetadata::from_columns(names.clone(), column_types.clone());
        let shared = first.clone();
        assert!(Arc::ptr_eq(&first.inner, &shared.inner));
        assert_eq!(first, shared);

        assert_eq!(first.column_index("col0"), Some(0));
        assert!(first.has_column_index());
        assert!(!second.has_column_index());
        assert!(!Arc::ptr_eq(&first.inner, &second.inner));

        assert_eq!(first, second);
        assert_eq!(second, first);
        let debug_output = format!("{first:?}");
        assert_eq!(debug_output, format!("{second:?}"));
        let expected_debug = format!(
            "ResultSetMetadata {{ column_names: {names:?}, column_types: {column_types:?}, undeclared_parameters: {{}} }}"
        );
        assert_eq!(debug_output, expected_debug);
        let alternate_debug_output = format!("{first:#?}");
        assert_eq!(alternate_debug_output, format!("{second:#?}"));

        assert_eq!(second.column_index("col1"), Some(1));
        assert!(second.has_column_index());
        assert_eq!(first, second);
        assert_eq!(second, first);
        assert_eq!(format!("{first:?}"), expected_debug);
        assert_eq!(format!("{second:?}"), expected_debug);
        assert_eq!(format!("{first:#?}"), alternate_debug_output);
        assert_eq!(format!("{second:#?}"), alternate_debug_output);

        let mut different_names = names.clone();
        different_names[0] = "other".to_string();
        let different = ResultSetMetadata::from_columns(different_names, column_types.clone());
        assert_ne!(first, different);

        let mut different_types = column_types.clone();
        different_types[0] = types::int64();
        let different_type_metadata =
            ResultSetMetadata::from_columns(names.clone(), different_types);
        assert_ne!(first, different_type_metadata);

        let mut undeclared = BTreeMap::new();
        undeclared.insert("p".to_string(), types::bool());
        let expected_parameters_debug = format!(
            "ResultSetMetadata {{ column_names: {names:?}, column_types: {column_types:?}, undeclared_parameters: {undeclared:?} }}"
        );
        let different_parameters = ResultSetMetadata::from_parts(names, column_types, undeclared);
        assert_ne!(first, different_parameters);
        assert_eq!(
            format!("{different_parameters:?}"),
            expected_parameters_debug
        );
    }
}
