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

use crate::generated::gapic_dataplane::model;
use crate::generated::gapic_dataplane::model::TypeAnnotationCode;
use crate::google::spanner::v1::Type as ProtoType;
use std::sync::LazyLock;

/// Spanner type definition.
#[derive(Clone, Debug, PartialEq, Default)]
#[repr(transparent)]
pub struct Type(pub(crate) model::Type);

macro_rules! define_type_code {
    ($($variant:ident = $val:expr),* $(,)?) => {
        /// Spanner type code.
        ///
        /// Maps directly to the gRPC type codes defined in
        /// [`crate::generated::gapic_dataplane::model::TypeCode`].
        #[derive(Clone, Debug, PartialEq, Eq, Copy, Hash, Default)]
        #[repr(i32)]
        #[non_exhaustive]
        pub enum TypeCode {
            /// Not specified.
            #[default]
            Unspecified = 0,
            $(
                #[doc = concat!("Spanner `", stringify!($variant), "` data type.")]
                $variant = $val
            ),*,
            /// An unknown or unsupported type code value.
            Unknown(i32),
        }

        impl From<i32> for TypeCode {
            fn from(value: i32) -> Self {
                match value {
                    0 => TypeCode::Unspecified,
                    $($val => TypeCode::$variant),*,
                    v => TypeCode::Unknown(v),
                }
            }
        }

        impl From<TypeCode> for i32 {
            fn from(value: TypeCode) -> Self {
                match value {
                    TypeCode::Unspecified => 0,
                    $(TypeCode::$variant => $val),*,
                    TypeCode::Unknown(v) => v,
                }
            }
        }

        impl TypeCode {
            #[inline]
            fn from_model(value: &model::TypeCode) -> Self {
                value.value().map_or(TypeCode::Unspecified, TypeCode::from)
            }
        }

        impl From<model::TypeCode> for TypeCode {
            #[inline]
            fn from(value: model::TypeCode) -> Self {
                Self::from_model(&value)
            }
        }

        impl From<TypeCode> for crate::generated::gapic_dataplane::model::TypeCode {
            fn from(value: TypeCode) -> Self {
                let v: i32 = value.into();
                v.into()
            }
        }
    };
}

// The values here must match the values in the `google.spanner.v1.TypeCode` enum.
// We cannot use the generated constants directly because they are not exposed as public constants.
// See https://github.com/googleapis/googleapis/blob/master/google/spanner/v1/type.proto
define_type_code!(
    Bool = 1,
    Int64 = 2,
    Float64 = 3,
    Float32 = 15,
    Timestamp = 4,
    Date = 5,
    String = 6,
    Bytes = 7,
    Array = 8,
    Struct = 9,
    Numeric = 10,
    Json = 11,
    Proto = 13,
    Enum = 14,
    Interval = 16,
    Uuid = 17,
);

impl From<model::Type> for Type {
    fn from(value: model::Type) -> Self {
        Type(value)
    }
}

impl From<Type> for model::Type {
    fn from(value: Type) -> Self {
        value.0
    }
}

impl Type {
    pub(crate) fn from_proto(value: ProtoType) -> Self {
        use gaxi::prost::FromProto;
        FromProto::<model::Type>::cnv(value)
            .unwrap_or_default()
            .into()
    }

    /// Returns the type code.
    #[inline]
    pub fn code(&self) -> TypeCode {
        TypeCode::from_model(&self.0.code)
    }

    /// Returns the element type of the array, or `None` if this type is not an array.
    ///
    /// # Example
    ///
    /// ```
    /// use google_cloud_spanner::types::{array, int64};
    ///
    /// let array_type = array(int64());
    /// assert_eq!(array_type.array_element_type(), Some(&int64()));
    /// ```
    pub fn array_element_type(&self) -> Option<&Type> {
        self.0.array_element_type.as_deref().map(Type::from_ref)
    }

    /// Returns the struct type metadata, or `None` if this type is not a struct.
    ///
    /// When `code() == TypeCode::Struct`, this provides the field names and
    /// their types. This is essential for reconstructing named fields from the
    /// positional `ListValue` wire format that Spanner uses for STRUCT values.
    pub fn struct_type(&self) -> Option<&model::StructType> {
        self.0.struct_type.as_deref()
    }

    /// Returns the fully qualified name of the proto or enum type, or an empty string if not applicable.
    ///
    /// # Example
    ///
    /// ```
    /// use google_cloud_spanner::types::proto;
    ///
    /// let proto_type = proto("examples.shipping.Address");
    /// assert_eq!(proto_type.proto_type_fqn(), "examples.shipping.Address");
    /// ```
    pub fn proto_type_fqn(&self) -> &str {
        &self.0.proto_type_fqn
    }

    /// Safely reinterprets a reference to the inner model type as a reference to Type.
    /// Logical safety is guaranteed by #[repr(transparent)].
    pub(crate) fn from_ref(v: &model::Type) -> &Self {
        // SAFETY: Type is #[repr(transparent)] wrapper around model::Type.
        unsafe { &*(v as *const model::Type as *const Type) }
    }
}

static TYPE_INT64: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Int64));
static TYPE_STRING: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::String));
static TYPE_BOOL: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Bool));
static TYPE_FLOAT32: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Float32));
static TYPE_FLOAT64: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Float64));
static TYPE_JSON: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Json));
static TYPE_BYTES: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Bytes));
static TYPE_TIMESTAMP: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Timestamp));
static TYPE_DATE: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Date));
static TYPE_NUMERIC: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Numeric));
static TYPE_UUID: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Uuid));
static TYPE_INTERVAL: LazyLock<Type> = LazyLock::new(|| create_type(TypeCode::Interval));
static TYPE_PG_NUMERIC: LazyLock<Type> = LazyLock::new(|| {
    let mut t = create_type(TypeCode::Numeric);
    t.0.type_annotation = TypeAnnotationCode::PgNumeric;
    t
});
static TYPE_PG_JSONB: LazyLock<Type> = LazyLock::new(|| {
    let mut t = create_type(TypeCode::Json);
    t.0.type_annotation = TypeAnnotationCode::PgJsonb;
    t
});
static TYPE_PG_OID: LazyLock<Type> = LazyLock::new(|| {
    let mut t = create_type(TypeCode::Int64);
    t.0.type_annotation = TypeAnnotationCode::PgOid;
    t
});

/// Returns a `Type` representing `INT64` (GoogleSQL) or `bigint` (PostgreSQL).
pub fn int64() -> Type {
    TYPE_INT64.clone()
}

/// Returns a `Type` representing `STRING` (GoogleSQL) or `character varying` (PostgreSQL).
pub fn string() -> Type {
    TYPE_STRING.clone()
}

/// Returns a `Type` representing `BOOL` (GoogleSQL) or `boolean` (PostgreSQL).
pub fn bool() -> Type {
    TYPE_BOOL.clone()
}

/// Returns a `Type` representing `FLOAT32` (GoogleSQL) or `real` (PostgreSQL).
pub fn float32() -> Type {
    TYPE_FLOAT32.clone()
}

/// Returns a `Type` representing `FLOAT64` (GoogleSQL) or `double precision` (PostgreSQL).
pub fn float64() -> Type {
    TYPE_FLOAT64.clone()
}

/// Returns a `Type` representing `JSON` (GoogleSQL).
pub fn json() -> Type {
    TYPE_JSON.clone()
}

/// Returns a `Type` representing `BYTES` (GoogleSQL) or `bytea` (PostgreSQL).
pub fn bytes() -> Type {
    TYPE_BYTES.clone()
}

/// Returns a `Type` representing `TIMESTAMP` (GoogleSQL) or `timestamp with time zone` (PostgreSQL).
pub fn timestamp() -> Type {
    TYPE_TIMESTAMP.clone()
}

/// Returns a `Type` representing `DATE` (GoogleSQL) or `date` (PostgreSQL).
pub fn date() -> Type {
    TYPE_DATE.clone()
}

/// Returns a `Type` representing `NUMERIC` (GoogleSQL) or `numeric` (PostgreSQL).
pub fn numeric() -> Type {
    TYPE_NUMERIC.clone()
}

/// Returns a `Type` representing `UUID` (GoogleSQL) or `uuid` (PostgreSQL).
pub fn uuid() -> Type {
    TYPE_UUID.clone()
}

/// Returns a `Type` representing `INTERVAL` (GoogleSQL) or `interval` (PostgreSQL).
pub fn interval() -> Type {
    TYPE_INTERVAL.clone()
}

/// Returns a `Type` representing `numeric` (PostgreSQL).
pub fn pg_numeric() -> Type {
    TYPE_PG_NUMERIC.clone()
}

/// Returns a `Type` representing `jsonb` (PostgreSQL).
pub fn pg_jsonb() -> Type {
    TYPE_PG_JSONB.clone()
}

/// Returns a `Type` representing `oid` (PostgreSQL).
pub fn pg_oid() -> Type {
    TYPE_PG_OID.clone()
}

/// Returns a `Type` representing `ARRAY<t>` (GoogleSQL) or `t[]` (PostgreSQL).
pub fn array(element_type: Type) -> Type {
    let mut t = create_type(TypeCode::Array);
    t.0.array_element_type = Some(Box::new(element_type.0));
    t
}

/// Returns a `Type` representing `PROTO` (GoogleSQL) with the given fully qualified proto type name.
///
/// Spanner uses the fully qualified proto type name to resolve the message schema from the
/// database's proto bundle when binding query parameters.
///
/// # Example
///
/// ```
/// use google_cloud_spanner::statement::Statement;
/// use google_cloud_spanner::types::proto;
///
/// // Protobuf message serialized to bytes (e.g. from `address_proto.encode_to_vec()`)
/// let address_payload = b"serialized-proto-address".to_vec();
///
/// let statement = Statement::builder(
///     "SELECT OrderId, ShippingAddress.city FROM Orders WHERE ShippingAddress = @address",
/// )
/// .add_typed_param("address", address_payload, proto("examples.shipping.Address"))
/// .build();
/// ```
pub fn proto(proto_type_fqn: impl Into<String>) -> Type {
    let mut proto_type = create_type(TypeCode::Proto);
    proto_type.0.proto_type_fqn = proto_type_fqn.into();
    proto_type
}

/// Returns a `Type` representing `ENUM` (GoogleSQL) with the given fully qualified proto type name.
///
/// Spanner stores protobuf enum values as integers corresponding to their tag numbers in the
/// proto definition. When binding enum parameters, provide the integer value and specify the
/// fully qualified enum type name.
///
/// # Example
///
/// ```
/// use google_cloud_spanner::statement::Statement;
/// use google_cloud_spanner::types::proto_enum;
///
/// // Enum value corresponding to the protobuf tag number (e.g. `OrderStatus::Shipped as i32 as i64`)
/// const STATUS_SHIPPED: i64 = 2;
///
/// let statement = Statement::builder("SELECT OrderId FROM Orders WHERE Status = @status")
///     .add_typed_param(
///         "status",
///         STATUS_SHIPPED,
///         proto_enum("examples.shipping.OrderStatus"),
///     )
///     .build();
/// ```
pub fn proto_enum(proto_type_fqn: impl Into<String>) -> Type {
    let mut enum_type = create_type(TypeCode::Enum);
    enum_type.0.proto_type_fqn = proto_type_fqn.into();
    enum_type
}

pub(crate) fn create_type(code: TypeCode) -> Type {
    Type(crate::generated::gapic_dataplane::model::Type {
        code: code.into(),
        array_element_type: None,
        struct_type: None,
        type_annotation: TypeAnnotationCode::Unspecified,
        proto_type_fqn: String::new(),
        _unknown_fields: Default::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::Hash;

    #[test]
    fn test_type_code_round_trip() {
        let codes = vec![
            TypeCode::Unspecified,
            TypeCode::Bool,
            TypeCode::Int64,
            TypeCode::Float64,
            TypeCode::Float32,
            TypeCode::Timestamp,
            TypeCode::Date,
            TypeCode::String,
            TypeCode::Bytes,
            TypeCode::Array,
            TypeCode::Struct,
            TypeCode::Numeric,
            TypeCode::Json,
            TypeCode::Proto,
            TypeCode::Enum,
            TypeCode::Interval,
            TypeCode::Uuid,
        ];

        for code in codes {
            let i: i32 = code.into();
            let c: TypeCode = i.into();
            assert_eq!(code, c);

            let generated: crate::generated::gapic_dataplane::model::TypeCode = code.into();
            let back: TypeCode = generated.into();
            assert_eq!(code, back);
        }
    }

    #[test]
    fn test_unknown_type_code() {
        let i = 999;
        let code: TypeCode = i.into();
        assert_eq!(code, TypeCode::Unknown(i));
        assert_eq!(i32::from(code), i);
    }

    #[test]
    fn test_unknown_type_code_from_generated() {
        use crate::generated::gapic_dataplane::model::type_code::UnknownValue;
        use wkt::internal::UnknownEnumValue;

        let i = 999;
        let unknown = UnknownValue(UnknownEnumValue::Integer(i));
        let generated = crate::generated::gapic_dataplane::model::TypeCode::UnknownValue(unknown);
        let code: TypeCode = generated.clone().into();
        assert_eq!(code, TypeCode::Unknown(i));

        let unknown_integer_type = Type::from(model::Type {
            code: generated,
            ..Default::default()
        });
        assert_eq!(unknown_integer_type.code(), TypeCode::Unknown(i));

        let unknown_string_type = Type::from(model::Type {
            code: model::TypeCode::UnknownValue(UnknownValue(UnknownEnumValue::String(
                "FUTURE_TYPE".to_string(),
            ))),
            ..Default::default()
        });
        assert_eq!(unknown_string_type.code(), TypeCode::Unspecified);
    }

    #[test]
    fn test_simple_types() {
        assert_eq!(int64().code(), TypeCode::Int64);
        assert_eq!(string().code(), TypeCode::String);
        assert_eq!(bool().code(), TypeCode::Bool);
        assert_eq!(float64().code(), TypeCode::Float64);
        assert_eq!(bytes().code(), TypeCode::Bytes);
        assert_eq!(timestamp().code(), TypeCode::Timestamp);
        assert_eq!(date().code(), TypeCode::Date);
        assert_eq!(numeric().code(), TypeCode::Numeric);
        assert_eq!(json().code(), TypeCode::Json);
        assert_eq!(float32().code(), TypeCode::Float32);
        assert_eq!(uuid().code(), TypeCode::Uuid);
        assert_eq!(interval().code(), TypeCode::Interval);
        // PG types are tested in test_pg_types
    }

    #[test]
    fn test_default_type() {
        let t = Type::default();
        assert_eq!(t.code(), TypeCode::Unspecified);
        assert_eq!(
            t.0.code,
            crate::generated::gapic_dataplane::model::TypeCode::Unspecified
        );
    }

    #[test]
    fn test_type_code_conversions() {
        let code = TypeCode::Int64;
        let integer_code: i32 = code.into();
        assert_eq!(
            integer_code, 2,
            "TypeCode::Int64 converted to i32 should equal 2"
        );

        let internal_code: crate::generated::gapic_dataplane::model::TypeCode = code.into();
        assert_eq!(
            internal_code,
            crate::generated::gapic_dataplane::model::TypeCode::Int64,
            "TypeCode::Int64 converted to model::TypeCode should match"
        );
    }

    #[test]
    fn test_from_type_traits() {
        let internal_type = crate::generated::gapic_dataplane::model::Type {
            code: crate::generated::gapic_dataplane::model::TypeCode::Bool,
            ..Default::default()
        };
        let converted_type: Type = internal_type.clone().into();
        assert_eq!(
            converted_type.code(),
            TypeCode::Bool,
            "converted Type should have Bool code"
        );

        let back: crate::generated::gapic_dataplane::model::Type = converted_type.into();
        assert_eq!(
            back.code, internal_type.code,
            "roundtripped model::Type code should match original"
        );
    }

    #[test]
    fn test_array_type() {
        let array_type = array(int64());
        assert_eq!(
            array_type.code(),
            TypeCode::Array,
            "array type should have Array code"
        );
        assert_eq!(
            array_type
                .array_element_type()
                .expect("array element type must be present")
                .code(),
            TypeCode::Int64,
            "array element type code should be Int64"
        );
    }

    #[test]
    fn test_pg_types() {
        assert_eq!(pg_numeric().code(), TypeCode::Numeric);
        assert_eq!(
            pg_numeric().0.type_annotation,
            TypeAnnotationCode::PgNumeric
        );

        assert_eq!(pg_jsonb().code(), TypeCode::Json);
        assert_eq!(pg_jsonb().0.type_annotation, TypeAnnotationCode::PgJsonb);

        assert_eq!(pg_oid().code(), TypeCode::Int64);
        assert_eq!(pg_oid().0.type_annotation, TypeAnnotationCode::PgOid);
    }

    #[test]
    fn array_element_type() {
        let expected_element_type = int64();
        let array_type = array(expected_element_type.clone());
        assert_eq!(
            array_type.array_element_type(),
            Some(&expected_element_type),
            "array element type should match the configured element type"
        );

        // Non-array types should return None
        assert_eq!(
            int64().array_element_type(),
            None,
            "int64 should not have an array element type"
        );
        assert_eq!(
            string().array_element_type(),
            None,
            "string should not have an array element type"
        );
        assert_eq!(
            Type::default().array_element_type(),
            None,
            "default Type should not have an array element type"
        );
    }

    #[test]
    fn test_auto_traits() {
        static_assertions::assert_impl_all!(Type: Send, Sync, Clone, std::fmt::Debug);
        static_assertions::assert_impl_all!(
            TypeCode: Send,
            Sync,
            Clone,
            Copy,
            std::fmt::Debug,
            PartialEq,
            Eq,
            Hash
        );
    }

    #[test]
    fn proto_and_enum_types() {
        let proto_column = proto("google.example.Customer");
        assert_eq!(
            proto_column.code(),
            TypeCode::Proto,
            "expected TypeCode::Proto for proto"
        );
        assert_eq!(
            proto_column.proto_type_fqn(),
            "google.example.Customer",
            "expected fully qualified proto type name"
        );

        let enum_column = proto_enum("google.example.CustomerStatus");
        assert_eq!(
            enum_column.code(),
            TypeCode::Enum,
            "expected TypeCode::Enum for proto_enum"
        );
        assert_eq!(
            enum_column.proto_type_fqn(),
            "google.example.CustomerStatus",
            "expected fully qualified enum type name"
        );

        // Non-proto/enum types should return an empty string
        assert_eq!(
            int64().proto_type_fqn(),
            "",
            "expected empty string for non-proto/enum types"
        );
        assert_eq!(
            Type::default().proto_type_fqn(),
            "",
            "expected empty string for default Type"
        );
    }
}
